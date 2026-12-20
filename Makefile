CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen
GOLANGCI_LINT_VERSION := v2.14.0

.PHONY: help generate manifests events-doc well-known-doc build build-bloodraven build-sidecar build-playground-chaos build-kubectl-plugin install-kubectl-plugin test test-unit test-component test-envtest bench-tenant-sweep test-e2e test-e2e-smoke test-integration test-license-roundtrip dst dst-repro fmt vet install-lint golangci-lint-version lint docker-build e2e-images chaos-list chaos-check chaos-run chaos-run-all chaos-run-all-profile course course-build course-verify course-verify-only course-check course-drift

##@ General

help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Build

build: build-bloodraven build-sidecar ## Build both operator and sidecar binaries

build-bloodraven: ## Build the operator binary
	go build -o bin/bloodraven ./cmd/bloodraven

build-sidecar: ## Build the sidecar binary
	go build -o bin/sidecar ./cmd/sidecar

build-playground-chaos: ## Build the playground chaos test runner
	go build -o bin/playground-chaos ./cmd/playground-chaos

# KUBECTL_PLUGIN_VERSION stamps the version string visible to
# `kubectl bloodraven version`. Pass `make build-kubectl-plugin
# KUBECTL_PLUGIN_VERSION=v0.2.0` at release time.
KUBECTL_PLUGIN_VERSION ?= dev

build-kubectl-plugin: ## Build the kubectl-bloodraven plugin binary
	go build -ldflags "-X main.Version=$(KUBECTL_PLUGIN_VERSION)" -o bin/kubectl-bloodraven ./cmd/kubectl-bloodraven

# install-kubectl-plugin drops the binary into the first writable
# directory on $PATH that looks like a kubectl plugin location. We try
# ~/.local/bin first (creating it if needed), then walk $PATH for any
# user-writable directory, and only fall back to /usr/local/bin when
# nothing else works — printing a clear message if even that requires
# sudo. Override with `make install-kubectl-plugin DEST=/some/dir`.
install-kubectl-plugin: build-kubectl-plugin ## Install the kubectl-bloodraven plugin onto $PATH
	@dest="$(DEST)"; \
	if [ -z "$$dest" ]; then \
	  cand="$${HOME}/.local/bin"; \
	  mkdir -p "$$cand" 2>/dev/null || true; \
	  if [ -d "$$cand" ] && [ -w "$$cand" ]; then dest="$$cand"; fi; \
	fi; \
	if [ -z "$$dest" ]; then \
	  IFS=:; for p in $$PATH; do \
	    [ -z "$$p" ] && continue; \
	    case "$$p" in /sbin|/usr/sbin|/bin|/usr/bin) continue;; esac; \
	    if [ -d "$$p" ] && [ -w "$$p" ]; then dest="$$p"; break; fi; \
	  done; unset IFS; \
	fi; \
	if [ -z "$$dest" ]; then \
	  if [ -w /usr/local/bin ]; then dest=/usr/local/bin; \
	  else \
	    echo "no writable directory found on \$$PATH; pick one and re-run, e.g.:"; \
	    echo "  sudo install -m 0755 bin/kubectl-bloodraven /usr/local/bin/kubectl-bloodraven"; \
	    echo "  make install-kubectl-plugin DEST=\$$HOME/bin"; \
	    exit 1; \
	  fi; \
	fi; \
	echo "installing bin/kubectl-bloodraven into $$dest"; \
	install -m 0755 bin/kubectl-bloodraven "$$dest/kubectl-bloodraven"; \
	echo "run 'kubectl bloodraven version' to verify"

docker-build: ## Build Docker images for both operator and sidecar
	docker build --target bloodraven -t bloodraven .
	docker build --target sidecar -t bloodraven-sidecar .

e2e-images: ## Build the five playground images the E2E suite loads into kind (and the sidecar's second tag)
	docker build --target bloodraven -t bloodraven:playground .
	docker build --target sidecar -t bloodraven-sidecar:playground .
	docker tag bloodraven-sidecar:playground bloodraven-sidecar:playground-next
	docker build -t bloodraven-counter:playground playground/counter-app
	docker build -t bloodraven-dashboard:playground playground/dashboard
	docker build -t bloodraven-dns-webhook:playground playground/dns-webhook

##@ Code Generation

generate: ## Regenerate deep copy code
	$(CONTROLLER_GEN) object paths=./api/...

manifests: ## Generate CRD and RBAC manifests
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:dir=config/crd/bases
	go run ./hack/crd-served-versions -dir config/crd/bases
	cp config/crd/bases/*.yaml charts/bloodraven/crds/
	$(CONTROLLER_GEN) rbac:roleName=bloodraven-role paths=./internal/controller/... output:rbac:dir=config/rbac

events-doc: ## Regenerate the Event reason reference in site/content/docs/8.observability/2.monitoring.md from api/v1beta1/events.go
	go test ./internal/apiregistry -run '^TestEventReasonDocTable$$' -count=1 -args -update

well-known-doc: ## Regenerate site/content/docs/4.configuration/12.well-known-metadata.md from api/v1beta1/well_known.go
	go test ./internal/apiregistry -run '^TestWellKnownMetadataDoc$$' -count=1 -args -update

##@ Testing

test: test-unit test-dst-quick test-component test-license-roundtrip ## Run fast tests (unit + DST quick sweep + component + license roundtrip) — default PR gate

test-all: ## Run all tests including integration (network listeners)
	go test -tags integration -race ./...

test-unit: ## Run unit tests under internal/ (except the DST, test-dst-quick), cmd/ and charts/ (chart render tests need helm)
	go test -race -timeout 20m $$(go list ./internal/... | grep -v '/internal/dst$$') ./cmd/... ./charts/...
	BLOODRAVEN_TEST_ENCRYPTED_BINLOGS=1 go test -race ./internal/sidecar

# The DST quick sweeps run as their own target and CI job: under -race the
# package alone takes about 19 minutes on a hosted runner, too close to the
# unit run's per-package timeout to share it.
test-dst-quick: ## Run the deterministic simulation package's quick sweeps and hand-built trials (internal/dst)
	go test -race -timeout 40m ./internal/dst/

test-component: ## Run component tests (cross-package with fakes, no real cluster)
	go test -race ./test/component/
	BLOODRAVEN_TEST_ENCRYPTED_BINLOGS=1 go test -race ./test/component/ -run 'TestArchiveWriters|TestPITRBinding|TestPITRPlanProperty|TestKnownLimitation'

test-license-roundtrip: ## Sign a throwaway token in Node and verify it with the Go verifier
	go test -race ./test/license-roundtrip/

test-envtest: ## Run envtest controller tests (real API server, no cluster)
	go test -race -tags envtest ./test/envtest/

# The tenant-sweep benchmark (issue #390): envtest plus the real
# MysqlDatabase reconciler plus the in-memory MySQL of
# internal/testing/fakemysql. Opt-in and slow; neither `make test` nor CI
# runs it. Knobs and output: test/TENANT_SWEEP_BENCH.md.
bench-tenant-sweep: ## Run the tenant-sweep benchmark (needs KUBEBUILDER_ASSETS unless BENCH_SCENARIOS=SNAP; BENCH_TENANTS, BENCH_SCENARIOS, BENCH_REPS, BENCH_LATENCY, BENCH_OUT; see test/TENANT_SWEEP_BENCH.md)
	@if [ -z "$${KUBEBUILDER_ASSETS}" ] && [ "$${BENCH_SCENARIOS}" != "SNAP" ] && [ "$${BENCH_SCENARIOS}" != "snap" ]; then \
		echo 'KUBEBUILDER_ASSETS is unset. Download the envtest binaries with setup-envtest and point it at them:' >&2; \
		echo '  export KUBEBUILDER_ASSETS="$$("$$(go env GOPATH)/bin/setup-envtest" use 1.36.2 -p path)"' >&2; \
		echo '(install setup-envtest with: go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest)' >&2; \
		exit 2; \
	fi
	go test -tags tenantbench -run '^TestTenantSweepBench$$' -timeout 8h -count=1 -v ./internal/controller/

E2E_PROFILE ?= release
E2E_JUNIT_OUT ?= playground/chaos-results/e2e-$(E2E_PROFILE)-junit.xml
E2E_ARGS ?=
# E2E_SHARD=<i>/<n> runs one of n disjoint parts of the profile (CI runs the
# full profile as 4 jobs, each on its own cluster). Empty runs all of it.
E2E_SHARD ?=

test-e2e: build-playground-chaos ## Run real-cluster E2E tests (E2E_PROFILE=release|smoke|full, E2E_SHARD=<i>/<n>; requires kind/k3d)
	./bin/playground-chaos run-all --profile="$(E2E_PROFILE)" --shard="$(E2E_SHARD)" --auto-reset --continue-on-failure --junit-out="$(E2E_JUNIT_OUT)" $(E2E_ARGS)

test-e2e-smoke: build-playground-chaos ## Run real-cluster E2E smoke (smoke profile — requires kind/k3d)
	$(MAKE) test-e2e E2E_PROFILE=smoke E2E_JUNIT_OUT=playground/chaos-results/e2e-smoke-junit.xml

test-integration: ## Run integration tests (network listener tests)
	go test -tags integration -race ./internal/platform/ ./test/component/

DST_ARGS ?=
dst: ## Run the DST saturation campaign (deterministic simulation of the failover loop)
	DST_FULL=1 DST_REPORT=$${DST_REPORT:-$(CURDIR)/playground/chaos-results/dst-report.txt} go test ./internal/dst/ -run TestDST_Campaign -v -count=1 -timeout 45m $(DST_ARGS)

dst-repro: ## Replay one DST seed with events + operator logs (DST_SEED=<n> [DST_SKIP=i,j] make dst-repro)
	go test ./internal/dst/ -run TestDST_Repro -v -count=1

##@ Code Quality

fmt: ## Format Go source files
	gofmt -w .

vet: ## Run go vet (and the build-tagged tenant-sweep benchmark, so it cannot rot)
	go vet ./...
	go vet -tags tenantbench ./internal/controller/

install-lint: ## Install the pinned golangci-lint into bin/ (also used by CI)
	GOBIN="$(CURDIR)/bin" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

golangci-lint-version: ## Print the pinned golangci-lint version (CI cache key)
	@echo $(GOLANGCI_LINT_VERSION)

lint: ## Run golangci-lint (install with make install-lint first)
	./bin/golangci-lint run ./...

##@ Playground

chaos-list: build-playground-chaos ## List registered chaos scenarios
	./bin/playground-chaos list

chaos-check: build-playground-chaos ## Verify the playground baseline is healthy
	./bin/playground-chaos check

chaos-run: build-playground-chaos ## Run a single scenario (SCENARIO=<id>)
	@if [ -z "$${SCENARIO}" ]; then echo "usage: make chaos-run SCENARIO=01-clean-primary-kill"; exit 2; fi
	./bin/playground-chaos run "$${SCENARIO}"

chaos-run-all: build-playground-chaos ## Run every registered chaos scenario in order
	./bin/playground-chaos run-all

chaos-run-all-profile: build-playground-chaos ## Run chaos scenarios filtered by profile (PROFILE=smoke|release|full)
	@if [ -z "$${PROFILE}" ]; then echo "usage: make chaos-run-all-profile PROFILE=smoke"; exit 2; fi
	./bin/playground-chaos run-all --profile="$${PROFILE}"

##@ Course

COURSE_DIR ?= course
COURSE_SLUG ?= course-bloodraven-in-production
COURSE_STATIC ?= site/public/courses

course-build: ## Build the "Bloodraven in Production" course site
	@# --frozen-lockfile when the lockfile is present (CI, and any clean
	@# checkout) so the committed site is reproducible and an upstream publish
	@# cannot silently change the built output; plain install only as a
	@# fallback. Bump the template with an explicit `bun update` and commit the
	@# rebuilt site alongside the lockfile.
	@#
	@# If a local build disagrees with CI on site.css, suspect the bun cache
	@# before the source: the template writes build output back into its own
	@# package directory (node_modules/witherspoon-course-template/.build/),
	@# and bun installs packages as hardlinks into the global cache, so that
	@# write poisons every later install on the machine. `bun pm cache rm &&
	@# rm -rf course/node_modules` restores agreement with a clean checkout.
	cd $(COURSE_DIR) && \
		if [ -f bun.lock ]; then bun install --frozen-lockfile; \
		else bun install; fi && \
		bun run build

course: course-build ## Build the course and sync it into site/public/courses
	rm -rf $(COURSE_STATIC)
	mkdir -p $(COURSE_STATIC)
	cp -r $(COURSE_DIR)/$(COURSE_SLUG)/dist/. $(COURSE_STATIC)/
	@echo "synced $$(find $(COURSE_STATIC) -type f | wc -l) file(s) into $(COURSE_STATIC)"

COURSE_SERVE_ADDR ?= 0.0.0.0
COURSE_SERVE_PORT ?= 8092

course-serve: course-build ## Serve the built course site for review (production build, never the dev server)
	@# Review and screenshot the *production* build. `npm run dev` in $(COURSE_DIR)
	@# runs Astro's Vite dev server, which injects /@vite/client and an HMR
	@# websocket into every page — fine for authoring, wrong for anything anyone
	@# is asked to sign off, because it is not the artefact that ships. This
	@# target serves exactly what `make course` copies into $(COURSE_STATIC).
	@echo "serving $(COURSE_DIR)/$(COURSE_SLUG)/dist on http://$(COURSE_SERVE_ADDR):$(COURSE_SERVE_PORT)/"
	@cd $(COURSE_DIR)/$(COURSE_SLUG)/dist && \
		python3 -m http.server $(COURSE_SERVE_PORT) --bind $(COURSE_SERVE_ADDR)

course-verify: course-build ## Run the course content gates and runtime tests
	@# Recursive invocation orders build before verification even under -j.
	@$(MAKE) --no-print-directory course-verify-only

course-verify-only: ## Run the course gates and runtime tests against the existing build (no rebuild)
	@test -d $(COURSE_DIR)/$(COURSE_SLUG)/dist || { echo "ERROR: no course build; run 'make course-build' first."; exit 1; }
	cd $(COURSE_DIR) && bun run verify && bun run test

course-check: course ## Fail if site/public/courses is stale relative to the course source
	@# Recursive rather than a `course course-drift` prerequisite list: make
	@# does not order prerequisites under -j, and the comparison is only
	@# meaningful after the rebuild has run.
	@$(MAKE) --no-print-directory course-drift

course-drift: ## Compare the committed course site against the working tree (no rebuild)
	@# Split out of course-check so CI can rebuild and compare in separate
	@# steps and tell a build failure apart from real drift.
	@# git status --porcelain, not git diff: diff only reports tracked files, so
	@# an untracked or newly added page under site/public/courses would slip past.
	@status="$$(git status --porcelain -- $(COURSE_STATIC))"; \
	if [ -n "$$status" ]; then \
		if git ls-files --error-unmatch $(COURSE_STATIC) >/dev/null 2>&1; then \
			echo "ERROR: $(COURSE_STATIC) is stale."; \
			echo "The committed course site no longer matches the course source."; \
			echo "Run 'make course' and commit the result."; \
		else \
			echo "ERROR: $(COURSE_STATIC) is not committed yet."; \
			echo "It is generated output that ships with the docs site, like charts/bloodraven/crds."; \
			echo "Run 'make course' and commit $(COURSE_STATIC)."; \
		fi; \
		echo "$$status" | head -20; \
		exit 1; \
	fi
	@echo "$(COURSE_STATIC) is up to date."
