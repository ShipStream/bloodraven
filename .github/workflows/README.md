# GitHub Actions Workflows

This directory contains the CI/CD automation for the Bloodraven MySQL operator.

---

## Workflows

### `ci.yml` — Continuous Integration

**Triggers:** Push to `main`, pull requests targeting `main`, and release calls through `workflow_call`

Superseded PR runs are cancelled. Pushes to `main` and release calls use unique run groups and do not cancel each other.

Pull requests run jobs for the areas they touch: Go jobs for Go-related source and configuration, docs-build for `site/`, course-check for `course/` or `site/public/courses/`, and license-roundtrip for either Go or site changes. Changes to `ci.yml`, shared CI actions or scripts, or `Makefile` select all jobs. Unknown paths, empty diffs, and diff failures also select all jobs. Pushes to `main` and release calls run everything.

| Job | Description |
|---|---|
| `changes` | Classifies changed paths and selects the affected jobs |
| `lint` | Runs `golangci-lint`, source-built with the repo's Go toolchain through `go install` (pinned in `Makefile`); binary cached by OS, architecture, Go version, and linter version |
| `build` | Compiles `cmd/bloodraven` and `cmd/sidecar` |
| `test-unit` | `make test-unit` — unit tests under `./internal/...` (excluding `internal/dst`), `./cmd/...` and `./charts/...` (installs a pinned Helm for the chart render tests) |
| `test-dst` | `make test-dst-quick` — deterministic simulation tests under `./internal/dst` with `-race` |
| `test-component` | `make test-component` — component tests under `./test/component/` |
| `test-envtest` | `make test-envtest` — controller tests using envtest (real API server); setup-envtest and the 1.37.x assets are cached weekly from main |
| `generate-check` | Runs `make generate && make manifests` and fails if files are stale |
| `license-roundtrip` | Go verifier round-trips a token signed by `site/scripts/sign-license-token.mjs` (no `node_modules` needed) |
| `docs-build` | Runs the site Node tests (`npm test`), builds the bloodraven.dev site under `site/`, and verifies `llms-full.txt` includes every docs page |
| `course-check` | Builds the course once, verifies and tests that build, then checks committed output for drift |
| `all-checks` | Summary job — accepts skipped jobs and fails on any failure or cancellation, including `changes`; use this as the single branch-protection required status check |

Go jobs restore a shared module cache and separate `race`, `plain`, `codegen`, and `lint` build caches. Only pushes to `main` save caches: test-unit owns `race`, build owns `plain` and modules, generate-check owns `codegen`, and lint owns `lint` (including golangci-lint's analysis cache). Build cache snapshots refresh weekly. Test jobs use `GOFLAGS=-count=1` so restored caches cannot reuse test results. PRs and release calls restore caches without saving them.

**Permissions:** `contents: read` (default)

---

### `deploy-site.yml` — bloodraven.dev Deploy

**Triggers:** Called by `release.yml` after a release is published, a
`release: published` event (prereleases skipped), and manual dispatch with an
optional `ref` input.

**Permissions:** `contents: read`

Uploads `site/` to the Railway service `bloodraven-site`, which builds it with
Nixpacks (see `site/railway.json`) and serves <https://bloodraven.dev>.

Until v1.8.0 (v1beta1) ships, the site is built from the latest published release tag,
not from `main`, so it never documents fields that no installable release has
(issue #237). Pushes to `main` do not deploy. To deploy a docs fix for the
released version, commit it to a branch cut from the release tag and run
`gh workflow run deploy-site.yml -f ref=<branch>`.

**Required secret:** `RAILWAY_TOKEN` — a Railway *project* token, which scopes
the CLI to a single project and environment with no interactive login. The
workflow fails fast when the secret is missing rather than letting the CLI
offer to create a new project.

**Optional variable:** `RAILWAY_SERVICE` — overrides the default service name
`bloodraven-site`.

> If the Railway project also has the GitHub repo connected for automatic
> deploys, disconnect it in the Railway dashboard. Otherwise Railway deploys
> every push to `main`, which would publish unreleased docs.

---

### `docs-link-check.yml` — Public Documentation Link Check

**Triggers:** Manual dispatch and nightly schedule.

The published site is <https://bloodraven.dev>. This workflow crawls it
and fails on same-site broken links or missing assets. It requires no
repository secrets.

---

### `release.yml` — Release Automation

**Triggers:** Push of a semver tag matching `v*.*.*`

**Permissions:** `contents: read` by default. Write scopes are granted per job: `contents: write` for the draft/publish release jobs and the Helm job (`gh-pages` push), `packages: write` for the image and Helm OCI pushes, and `id-token: write` only for the image job (cosign OIDC signing).

CI, the shared E2E image build and the arm64 E2E gate start in parallel. The two amd64 E2E gates consume the shared images; the arm64 gate builds its own on an arm64 runner (`e2e-arm64.yml`, below). The draft release waits for all four gates to pass: CI, smoke (amd64), smoke (arm64), and encryption.

Steps:

1. **CI gate** — Runs the full `ci.yml` suite through `workflow_call` against the tagged SHA: lint, build, unit, component, envtest, generate and CRD drift checks, license roundtrip, site build and `llms-full.txt` coverage, and course checks. Nothing publishes until the `CI gate` job confirms success.
2. **Draft release** — Creates a draft GitHub Release with image locations, Helm chart locations, install examples, and auto-generated notes.
3. **Docker images** — Builds multi-arch (`linux/amd64` + `linux/arm64`) images for both targets:
   - `ghcr.io/shipstream/bloodraven:{version}` and `:latest`
   - `ghcr.io/shipstream/bloodraven-sidecar:{version}` and `:latest`
4. **Cosign image signing** — Keyless OIDC signing via Sigstore (no secrets required).
5. **Helm chart** — Updates `Chart.yaml` `version`/`appVersion` from the tag, packages the chart, then publishes it to both GitHub Pages and GHCR OCI. The chart is not signed; only the images are.
6. **Publish release** — After Docker and Helm jobs both succeed, the draft release is published. If either fails, the release remains in draft state.
7. **Post-release checks** — After publishing, and unable to block it: `e2e-full` (the release E2E profile on kind) and `cloud-smoke` (the published chart and images on EKS, EKS Graviton, GKE, AKS and ROSA; see below). Both run for prereleases too.

Release output locations:

- Operator image: `ghcr.io/shipstream/bloodraven:{version}`
- Sidecar image: `ghcr.io/shipstream/bloodraven-sidecar:{version}`
- Helm repo: `https://raw.githubusercontent.com/ShipStream/bloodraven/gh-pages`
- Helm OCI repo: `oci://ghcr.io/shipstream/bloodraven/helm`

Helm repo install example:

```bash
helm repo add bloodraven https://raw.githubusercontent.com/ShipStream/bloodraven/gh-pages
helm repo update
helm install bloodraven bloodraven/bloodraven --version 1.2.3
```

Helm OCI install example:

```bash
helm install bloodraven oci://ghcr.io/shipstream/bloodraven/helm/bloodraven --version 1.2.3
```

#### How to trigger a release

```bash
git tag v1.2.3
git push origin v1.2.3
```

This publishes Docker images, creates a GitHub Release, commits the packaged chart + `index.yaml` to the `gh-pages` branch, and pushes the chart to GHCR as an OCI artifact automatically.

A tag with a hyphen, such as `v1.7.0-rc.0`, publishes a prerelease. Its images get no `latest` tag, its GitHub Release is marked as a prerelease and not as latest, and the site is not redeployed. Helm installs the chart only with `--devel` or an explicit `--version`.

#### Required setup for Helm chart publishing

The `gh-pages` branch must exist (can be empty). The release workflow bootstraps it automatically, or create it once with:

```bash
git checkout --orphan gh-pages
git rm -rf .
git commit --allow-empty -m "init gh-pages"
git push origin gh-pages
git checkout main
```

The chart repo is served directly off the `gh-pages` branch via `raw.githubusercontent.com` — no GitHub Pages required. (GitHub Pages is unusable here: the org's Pages custom domain `docs.shipstream.io` is owned by the Mintlify dev center, so `https://shipstream.github.io/bloodraven` redirects there and 404s.) The Helm chart repository URL is:
`https://raw.githubusercontent.com/ShipStream/bloodraven/gh-pages`

---

### `e2e.yml` / `_e2e.yml` / `_e2e-images.yml` — Real-Cluster E2E

**Triggers:**

- Nightly schedule (release profile plus dedicated encryption scenario)
- Manual dispatch with profile selection (smoke / release / full) plus encryption. `full` runs as four shard jobs (see below)
- Pull requests while the `e2e` label is present (smoke profile plus encryption; re-runs on push, adding other labels does not re-trigger)

The reusable workflow (`_e2e.yml`) creates a kind cluster with Calico CNI and deploys the playground. Normal jobs run `playground-chaos run-all` with the selected profile. The dedicated encryption job creates the group with MySQL and escrow TLS from its first generation, adopts encryption with `playground/enable-encryption.sh`, and runs `48-keyring-seal-and-rotation` explicitly. This covers adoption, sealing, key placement, replica rotation, pod replacement, and post-rotation reads against real MySQL without overlapping a separate live TLS rollout. Jobs upload JUnit results where available, chaos forensics, setup logs, and kind logs as artifacts.

Two more targeted jobs cover paced rollouts (#244), on the same triggers:

- `paced-rollout` runs `73-paced-rollout-bad-build-halt` on the normal playground. The scenario is also in the release profile; this job is what runs it on a labelled PR, where the profile job is smoke.
- `upgrade` is the upgrade E2E. `_e2e.yml` takes `upgrade-from: "1.7.0"` and then installs the published v1.7.0 chart and images with `./playground/upgrade-e2e.sh install` instead of the build under test, on a kind cluster with a fourth worker (`kind-config: .github/kind/e2e-upgrade.yaml`). `74-upgrade-paced-rollout` creates two more groups, upgrades to the build (its CRDs first, then `helm upgrade --reuse-values` with the operator and sidecar images set to the build) and checks that every MySQL pod rolls, one group at a time. Scenario 74 also writes continuously from a client pod through the playground primary Service while holding the promotable standby behind with two-stage `SOURCE_DELAY` (`45s` to prove pre-fence refusal without fencing, then `10s` to prove post-fence GTID catch-up from a measured lag window). It verifies each acknowledged ID on the final writer and every caught-up replica, exact GTID equality with zero errant GTIDs, and identical run-ID sets across all sites. The `e2e-upgrade-client-writes` artifact is uploaded on success and on failure when the report is available. It includes the client journal, errors, longest interval between acknowledgements, handoff samples, lag-at-fence measurements, per-site GTID convergence, source chart and candidate commit and images. Advance the baseline through `upgrade-from` in `e2e.yml` and review the scenario's assumptions about the source workloads. The upgrade job also runs on PRs labeled `e2e`. The install also creates one object of every kind through `shipstream.io/v1alpha1`; `78-upgrade-storage-migration` then runs `kubectl bloodraven migrate-storage` and requires `storedVersions == [v1beta1]` with every object intact; `01-clean-primary-kill` then runs one failover on the upgraded, migrated cluster. The chart and the images are public, so the job needs no registry login.

The reusable image producer (`_e2e-images.yml`) builds the five playground images once per workflow run (and tags the sidecar a second time, `bloodraven-sidecar:playground-next`, which scenario 73 uses as a new release's default sidecar image) and shares an `e2e-images` artifact retained for seven days. Both E2E jobs and all three release E2E jobs load that artifact. If it is unavailable or cannot be loaded, each consumer warns and rebuilds locally with `make e2e-images`; callers that omit `images-artifact` also build locally.

Profiles:
| Profile | Scenarios | Use case |
|---|---|---|
| `smoke` | 4 (~5 min) | PR label gate, release gates (amd64 and arm64), fast feedback |
| `release` | 28, one job | Nightly and post-release |
| `full` | All registered except quarantined, four shard jobs | Full regression (manual dispatch only) |

**Full profile shards.** One job cannot finish the full profile inside its timeout (#236), so `e2e.yml` runs it in a job of its own, `e2e-full`: a matrix of four jobs named `e2e-full (N) / Real-cluster E2E (full N/4)`. The `e2e` job (smoke, release) is skipped for `profile=full`. Each creates its own kind cluster and runs `playground-chaos run-all --profile=full --shard=N/4`. The runner assigns the scenarios (`runner.SelectShard`): the parts are disjoint, their union is the profile, and they are balanced by each scenario's `Timeout` plus a reset allowance (the runner keeps no measured durations). `./bin/playground-chaos list --profile=full --shard=N/4` prints a part. Go tests pin the layout: `TestProfileShardsCoverProfile` (no scenario can fall out of every shard) and `TestFullProfileShardsFitCIJob` (each shard's budget fits the 300-minute job timeout; when it fails, add a shard to the matrix list and raise `shards` in `e2e.yml`). A failed shard fails the run; the other shards still finish (`fail-fast: false`). Artifacts are per shard: `e2e-full-shard-N-of-4-junit`, `-forensics`, `-kind-logs`, `-setup-logs`.

Every E2E job writes a per-scenario table (pass, fail, not run) to its job summary. `run-all` rewrites the JUnit report after each scenario, so a job that is cancelled at its timeout still uploads the results so far and its forensics, and the summary lists the scenarios that never ran.

The release workflow (`.github/workflows/release.yml`) blocks publishing on the smoke failover gate (amd64), the same gate on arm64 (`e2e-arm64.yml`) and the dedicated encryption adoption/rotation gate. The broader release profile still runs after publishing for extended validation, on amd64.

**Permissions:** `contents: read` (default)

---

### `e2e-arm64.yml` — arm64 Release E2E

**Triggers:** Called by `release.yml` as the `E2E gate (smoke profile, arm64)` pre-publish gate, and manual dispatch (`gh workflow run e2e-arm64.yml --ref <branch>`). Never on pull requests, pushes or the nightly schedule: `TestArm64E2EOnlyOnReleases` (`internal/playground/runner`) fails if any other workflow calls it or passes `arch: arm64` to the reusable E2E workflows, or if `draft-release` stops needing it.

It runs the smoke profile on GitHub's hosted arm64 runner (`ubuntu-24.04-arm`, free for public repositories):

1. `_e2e-images.yml` with `arch: arm64` builds the five playground images natively on the arm64 runner (no QEMU, no cross-compile) and uploads them as `e2e-images-arm64`.
2. `_e2e.yml` with `arch: arm64` loads them into an arm64 kind cluster (`kindest/node:v1.35.0`, Calico v3.28.0) and runs `playground-chaos run-all --profile=smoke`.

Every external image the playground and the smoke scenarios pull publishes an arm64 variant (checked with `docker buildx imagetools inspect`): `mysql:9.7`, `kindest/node:v1.35.0`, the Calico v3.28.0 images, `registry.k8s.io/external-dns/external-dns:v0.15.1`, `docker.dragonflydb.io/dragonflydb/dragonfly:v1.38.0`, `rustfs/rustfs:1.0.4`, `busybox:1.36`, `gcr.io/distroless/static-debian12:nonroot` and `golang:1.27-alpine`. The one that does not is the default backup image, `container-registry.oracle.com/mysql/community-server:9.7` (Oracle publishes arm64 under a separate `-aarch64` tag), which is why this workflow runs the smoke profile only: the release profile's backup and PITR scenarios would start their Jobs from it.

`.github/scripts/e2e-check-arch.sh` fails the job when the runner, or any image under test, is not the requested architecture. An image of the wrong architecture loads into kind without complaint and only fails as `exec format error` in a crash-looping pod, and a gate that silently ran amd64 images would pass without testing arm64. A prebuilt artifact of the wrong architecture is treated like an unloadable one: the job warns and rebuilds natively.

In `_e2e.yml`, a non-amd64 `arch` appends to the job name (`Real-cluster E2E (smoke, arm64)`), the artifact names (`e2e-smoke-arm64-junit`, `-forensics`, `-kind-logs`, `-setup-logs`) and the concurrency group, so the amd64 and arm64 smoke gates of one release neither cancel nor overwrite each other. With the default `arch: amd64` every name is what it was before.

**Permissions:** `contents: read` (default)

---

### `cloud-smoke.yml` / `_cloud-smoke.yml` / `cloud-smoke-reaper.yml` — Managed-Cloud Smoke

**Triggers:** `_cloud-smoke.yml` is called by `release.yml` after every published release (`-rc` included) and by `cloud-smoke.yml`, a manual dispatch with `version` (a published release) and `platforms` (comma-separated `eks`, `eks-arm64`, `gke`, `aks`, `openshift`). Never on pull requests, pushes or a schedule. `cloud-smoke-reaper.yml` is scheduled every 6 hours and can be dispatched (dry run by default when dispatched).

**Permissions:** `contents: read`; `id-token: write` for the cloud OIDC logins; `issues: write` for the report job.

Jobs of `_cloud-smoke.yml`:

| Job | Description |
|---|---|
| `plan` | Picks the requested platforms whose credentials are configured; each missing one gets a notice and a "skipped" row in the report |
| `smoke` | One job per platform: create a cluster, install the release the production way (`hack/cloud-smoke/install.sh`), run the scenarios, collect diagnostics on failure, tear down (`if: always()`), upload `cloud-smoke-<platform>` (JUnit, forensics, facts, diagnostics) |
| `teardown` | Tears each platform down again, also when the smoke job was cancelled or timed out; a no-op when nothing is left |
| `report` | Job summary table per platform (Kubernetes version, node arch, passed/failed/skipped, durations); on any failure opens, or comments on, the issue `Cloud smoke failed for v<version>` labelled `cloud-smoke` |

A failure does not block or roll back the release. The reaper deletes only resources tagged `owner=bloodraven-ci` whose names start with `br-smoke-` and whose `created-at` tag is older than their `ttl-hours` tag (6 h).

Credentials live in the `cloud-smoke` environment: OIDC roles for AWS, GCP and Azure, and one secret, `CLOUD_SMOKE_ROSA_TOKEN`, for ROSA. The variable list, least-privilege policies (`hack/cloud-smoke/iam/`), cost per run and how to run one platform from a workstation are in [`hack/cloud-smoke/README.md`](../../hack/cloud-smoke/README.md).

---

### `scan.yml` — Trivy Security Scan

**Triggers:** Pull requests targeting `main` unless all changes are under `site/`, `course/`, `proposals/`, `skills/`, or `.agents/` (trees excluded from the image context); daily at 06:17 UTC on `main`; manual dispatch

Superseded PR runs are cancelled.

**Required permissions:** `security-events: write` (for SARIF upload to the Security tab)

Builds all four image variants (2 targets × 2 architectures) and runs Trivy on each:

- Fails the job on any `CRITICAL` or `HIGH` fixable CVEs
- Uploads SARIF results to the GitHub Security tab for same-repository PRs and non-PR runs, including scheduled scans on `main`

---

## Dependabot (`.github/dependabot.yml`)

Weekly automated dependency updates for:
- **Go modules** (`gomod`) — patch and minor updates are grouped into a single PR
- **GitHub Actions** (`github-actions`)
- **Docker** base images in `Dockerfile`

---

## Secrets / Variables

| Name | Required by | Description |
|---|---|---|
| `GITHUB_TOKEN` | All workflows | Automatically provided by GitHub Actions |
| `CLOUD_SMOKE_*` variables, secret `CLOUD_SMOKE_ROSA_TOKEN` | `_cloud-smoke.yml`, `cloud-smoke-reaper.yml` | In the `cloud-smoke` environment; optional per platform (see `hack/cloud-smoke/README.md`) |
Cosign signing uses keyless OIDC and relies only on `id-token: write` permission.
