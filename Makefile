# Makefile — the local quality gate for labor-performance.
#
# Every target below mirrors a sensor in .github/workflows/ci.yml, so the
# same feedback CI gives you post-push is available locally, pre-commit.
# See CLAUDE.md's "Local quality gate" section.
#
# Restored to match CI reality 2026-09-14: this file's header previously
# claimed "v1 deliberately has NO mutation/bdd targets", but
# .github/workflows/ci.yml has run bdd, arch-test, mutation-fast, mutation,
# vuln, and api-lint as real blocking/scheduled jobs all along -- there was
# just no local target to invoke them with, so `make check-all` covered far
# less than what actually gates a merge. Targets added below so the local
# gate is a true preview of CI again.

GO                 ?= go
GOLANGCI_LINT      ?= golangci-lint
GOLANGCI_VERSION   := v2.13.1
GREMLINS_VERSION   := v0.6.0

COVERAGE_OUT       := coverage.out
# internal/analytics is inside the gate alongside domain/application: it is
# the analytical READ MODEL (ADR 0007) — pure, dependency-free aggregation
# logic that decides whether a mean exists at all, which is exactly the
# kind of code the gate is for. Keep this list in sync with ci.yml's
# -coverpkg.
COVERAGE_PKGS      := ./internal/domain/...,./internal/application/...,./internal/analytics/...
COVERAGE_THRESHOLD := 90

# The per-PR mutation loop (`mutation-fast`), the single list the CI job runs
# through `make mutation-fast`. Every domain package is mutated on every PR:
# the LaborStandard aggregate (standard, measured by its model-based test)
# plus the immutable-fact and policy packages (performance, idleness, shared).
# See PBT.md "Model-based coverage" and MUTATION.md. Thresholds, workers and
# the timeout coefficient come from .gremlins.yaml.
MUTATION_FAST_PKGS := ./internal/domain/idleness ./internal/domain/performance ./internal/domain/shared ./internal/domain/standard

.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check lint test coverage integration-kafka-testcontainers bdd contract chart-test arch-test mutation-fast mutation vuln api-lint check check-all

help:
	@echo "labor-performance — local quality gate (targets mirror .github/workflows/ci.yml)"
	@echo ""
	@echo "  help              Print this list of targets (default target)"
	@echo "  build             go build ./..."
	@echo "  vet               go vet ./..."
	@echo "  fmt               gofmt -w . — format the tree in place"
	@echo "  fmt-check         Fail if gofmt -l . is non-empty (the CI-style check)"
	@echo "  lint              golangci-lint run ./... (pinned $(GOLANGCI_VERSION) in CI)"
	@echo "  test              go test ./... -race — unit + httptest + fake-reader kafka, no broker/DB needed"
	@echo "  coverage          CI coverage command + the $(COVERAGE_THRESHOLD)% gate"
	@echo "  integration-kafka-testcontainers  Build-tagged Kafka consumer test with an isolated Testcontainers broker"
	@echo "  bdd               godog/Gherkin acceptance tests"
	@echo "  contract          scripts/contract-test.sh — Schemathesis vs apis/openapi.yaml"
	@echo "                    (boots the service on Postgres + Kafka: DATABASE_URL, KAFKA_BROKERS; needs st: pip install"
	@echo "                     'schemathesis==4.28.0')"
	@echo "  chart-test        Helm chart render + Service selector tests (helm + PyYAML)"
	@echo "  arch-test         Architecture fitness tests (internal/architecture/)"
	@echo "  mutation-fast     Blocking per-PR mutation loop, one gremlins run per package in MUTATION_FAST_PKGS"
	@echo "  mutation          Exhaustive mutation run over the whole domain layer (slow)"
	@echo "  vuln              Known CVEs in the dependency graph and the Go stdlib"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo "  api-lint          Spectral lint on openapi.yaml, openapi-reports.yaml, asyncapi.yaml"
	@echo ""
	@echo "  check             FAST bundle: fmt-check vet build lint test"
	@echo "  check-all         check + coverage + arch-test + bdd — run this before pushing"

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

fmt-check:
	@files=$$(gofmt -l .); \
	if [ -n "$$files" ]; then \
		echo "gofmt: the following files are not formatted:"; \
		echo "$$files" | sed 's/^/  /'; \
		echo "run 'make fmt' to fix them"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

lint:
	@if ! command -v $(GOLANGCI_LINT) >/dev/null 2>&1; then \
		echo "golangci-lint is not installed (or not on PATH)."; \
		echo "Install the exact version CI pins:"; \
		echo "  go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)"; \
		exit 1; \
	fi
	$(GOLANGCI_LINT) run ./...

test:
	$(GO) test ./... -race

# The ONLY definition of the coverage scope and gate: the CI `test` job runs
# `make coverage` (gap 16d). Harness repo_lint rule R11 (coverage-scope)
# forbids a workflow running `go test -coverpkg=...` itself, so the package
# set cannot drift again. Change the scope or threshold here only.
coverage:
	$(GO) test ./... -race -coverprofile=$(COVERAGE_OUT) -coverpkg=$(COVERAGE_PKGS)
	@COVERAGE=$$($(GO) tool cover -func=$(COVERAGE_OUT) | awk '/^total:/ {print $$3}' | tr -d '%'); \
	echo "Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: $(COVERAGE_PKGS))"; \
	if [ -n "$$GITHUB_STEP_SUMMARY" ]; then \
		echo "### Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: \`$(COVERAGE_PKGS)\`)" >> "$$GITHUB_STEP_SUMMARY"; \
	fi; \
	if awk -v c="$$COVERAGE" -v t="$(COVERAGE_THRESHOLD)" 'BEGIN { exit !(c < t) }'; then \
		echo "::error::coverage $${COVERAGE}% is below the $(COVERAGE_THRESHOLD)% gate"; \
		exit 1; \
	fi

# Starts an isolated Kafka Testcontainers broker; no external broker is needed.
integration-kafka-testcontainers:
	$(GO) test -tags=integration ./internal/adapters/inbound/kafka/... -run TestConsumer_ProjectsRealBrokerMessages -v

bdd:
	$(GO) test ./... -run TestFeatures -v

# Property-based contract tests against apis/openapi.yaml — mirrors the
# `contract` CI job. Not part of check/check-all (needs Python tooling
# installed AND a real Postgres + Kafka: export DATABASE_URL and
# KAFKA_BROKERS, see the header of scripts/contract-test.sh); CI runs it as
# its own job on every push and PR against service containers.
contract:
	./scripts/contract-test.sh

# Helm chart render and Service selector tests — mirrors the `chart-tests`
# CI job. Needs helm and Python 3 with PyYAML on PATH.
chart-test:
	bash charts/labor-performance/tests/render_test.sh
	sh charts/labor-performance/tests/render-assertions.sh
	python3 charts/labor-performance/tests/test_service_selectors.py

arch-test:
	$(GO) test ./internal/architecture/... -v

mutation-fast:
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; \
		exit 1; \
	fi
	@set -e; for pkg in $(MUTATION_FAST_PKGS); do \
		echo "gremlins unleash $$pkg"; \
		gremlins unleash "$$pkg" || exit 1; \
	done

mutation:
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; \
		exit 1; \
	fi
	gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30

vuln:
	@if ! command -v govulncheck >/dev/null 2>&1; then \
		echo "govulncheck is not installed."; \
		echo "install it with:"; \
		echo "  go install golang.org/x/vuln/cmd/govulncheck@v1.10.0"; \
		exit 1; \
	fi
	govulncheck ./...

api-lint:
	@if ! command -v spectral >/dev/null 2>&1; then \
		echo "spectral is not installed."; \
		echo "install it with:"; \
		echo "  npm install -g @stoplight/spectral-cli@6.16.3"; \
		exit 1; \
	fi
	spectral lint apis/openapi.yaml --ruleset .spectral.yaml --fail-severity=warn
	spectral lint apis/openapi-reports.yaml --ruleset .spectral.yaml --fail-severity=warn
	spectral lint apis/asyncapi.yaml --ruleset .spectral.asyncapi.yaml --fail-severity=warn

# The fast self-correction loop: run this after every change, before committing.
# --- property-based and fuzz tests (harness-template v4, fleet rule property-and-fuzz-testing) ---------
# Property tests use pgregory.net/rapid (`rapid.Check`, `rapid.T.Repeat`); fuzz tests are native Go `Fuzz*`.
# Both already run under `make test` (rapid at its default 100 checks, fuzz targets on their committed seed
# corpus), so these two targets only turn the volume up.
FUZZTIME ?= 10s
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

check: fmt-check vet build lint test

# The fuller gate a human runs before pushing.
check-all: check coverage arch-test bdd

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook: format, vet, fitness tests, and the tests of
# the packages changed vs HEAD. The full gate stays `make check` / `make check-all`.
check-fast: fmt-check vet arch-test
	@pkgs="$$(python3 scripts/harness/hook.py changed-pkgs)"; \
	if [ -n "$$pkgs" ]; then go test $$pkgs; else echo "check-fast: no changed Go packages"; fi

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py
	python3 scripts/harness/test_contract_hooks.py
