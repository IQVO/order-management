# Makefile — the local quality gate for order-management.
#
# Every target below mirrors a sensor in .github/workflows/ci.yml, so the same
# feedback CI gives you post-push is available locally, pre-commit. This is the
# "keep quality left" idea: shift the sensors left so an agent (or a human) can
# self-correct before code leaves the machine.
#
# See CLAUDE.md -> "Local quality gate".
#
# Restored to fleet parity 2026-09-13: bdd/arch-test/mutation/mutation-fast/
# vuln targets were shipped in PR #34 then silently dropped from this file
# in PR #35's "harden security" pass, even though the backing files
# (.gremlins.yaml, features/*.feature, internal/architecture/) were never
# removed. check-all now matches the rest of the fleet's shape (check +
# coverage + arch-test + bdd) instead of stopping at coverage alone.

GO                 ?= go
GOLANGCI_LINT      ?= golangci-lint
GOLANGCI_VERSION   := v2.13.1
GREMLINS_VERSION   := v0.6.0

COVERAGE_OUT       := coverage.out
COVERAGE_PKGS      := ./internal/domain/...,./internal/application/...
COVERAGE_THRESHOLD := 90
BASE_REF           ?= origin/develop

.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check lint test integration coverage bdd arch-test mutation-fast mutation vuln contract contract-breaking chart-test check check-all

help:
	@echo "order-management — local quality gate (targets mirror .github/workflows/ci.yml)"
	@echo ""
	@echo "  help          Print this list of targets (default target)"
	@echo "  build         go build ./..."
	@echo "  vet           go vet ./..."
	@echo "  fmt           gofmt -w . — format the tree in place"
	@echo "  fmt-check     Fail if gofmt -l . is non-empty (the CI-style check)"
	@echo "  lint          golangci-lint run ./... (pinned $(GOLANGCI_VERSION) in CI)"
	@echo "  test          go test ./... -race — unit + httptest, no DB needed"
	@echo "  integration   Run Kafka + Postgres integration tests (Docker only; each test boots its own Testcontainers)"
	@echo "  coverage      CI coverage command + the $(COVERAGE_THRESHOLD)% gate"
	@echo "  bdd           godog/Gherkin acceptance tests (features/*.feature)"
	@echo "  arch-test     Architecture fitness tests (internal/architecture/)"
	@echo "  mutation-fast Fast blocking mutation subset (thresholds in .gremlins.yaml)"
	@echo "  mutation      Exhaustive mutation run over the whole domain layer (slow)"
	@echo "  vuln          Known CVEs in the dependency graph and the Go stdlib"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo "  contract      scripts/contract-test.sh — Schemathesis vs apis/openapi.yaml"
	@echo "  contract-breaking  Canonical spec breaking gate vs BASE_REF (oasdiff --fail-on ERR + asyncapi_breaking.py)"
	@echo "  chart-test    Helm chart render/selector/probe tests (helm + PyYAML)"
	@echo ""
	@echo "  check       FAST bundle: fmt-check vet build lint test"
	@echo "  check-all   check + coverage + arch-test + bdd — run this before pushing"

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

# Every package with a //go:build integration test, via ./... (a hand-kept
# list omitted two suites; see the integration job in ci.yml).
integration:
	$(GO) vet -tags=integration ./...
	$(GO) test -tags=integration ./... -race -count=1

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

bdd:
	$(GO) test ./... -run TestFeatures -v

arch-test:
	$(GO) test ./internal/architecture/... -v

# Every class-A (stateful aggregate) domain package; keep in step with the
# mutation-fast job in .github/workflows/ci.yml (PBT.md "Model-based coverage").
MUTATION_FAST_PKGS := ./internal/domain/order ./internal/domain/releaseconfirmation

mutation-fast:
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; \
		exit 1; \
	fi
	for p in $(MUTATION_FAST_PKGS); do gremlins unleash "$$p" || exit 1; done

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

# Property-based contract tests against apis/openapi.yaml — mirrors the
# `contract` CI job. Not part of check/check-all (needs Python tooling
# on PATH, and a free loopback port).
contract:
	./scripts/contract-test.sh

# Spec breaking-change gate — local mirror of the `spec-breaking` CI job (the
# canonical producer kit, docs/spec-breaking-kit.md in warehouse-harness-template):
# `oasdiff breaking --fail-on ERR` over every changed apis/openapi*.yaml and
# scripts/harness/asyncapi_breaking.py over apis/asyncapi.yaml, both against
# BASE_REF (default origin/develop). --fail-on ERR is load-bearing: without it
# oasdiff prints breaking changes and still exits 0. oasdiff runs when installed
# (go install github.com/oasdiff/oasdiff@v1.38.0); the AsyncAPI gate always runs.
contract-breaking:
	python3 scripts/harness/asyncapi_breaking.py --self-check
	python3 scripts/harness/test_asyncapi_breaking.py
	@tmp="$$(mktemp -d)"; rc=0; \
	if git cat-file -e "$(BASE_REF):apis/asyncapi.yaml" 2>/dev/null; then \
		git show "$(BASE_REF):apis/asyncapi.yaml" > "$$tmp/asyncapi.yaml"; \
		python3 scripts/harness/asyncapi_breaking.py "$$tmp/asyncapi.yaml" apis/asyncapi.yaml || rc=1; \
	fi; \
	if command -v oasdiff >/dev/null 2>&1; then \
		for spec in apis/openapi*.yaml; do \
			git cat-file -e "$(BASE_REF):$$spec" 2>/dev/null || continue; \
			git show "$(BASE_REF):$$spec" > "$$tmp/$$(basename $$spec)"; \
			oasdiff breaking --fail-on ERR "$$tmp/$$(basename $$spec)" "$$spec" || rc=1; \
		done; \
	else \
		echo "oasdiff not installed — REST breaking gate skipped locally (go install github.com/oasdiff/oasdiff@v1.38.0)"; \
	fi; \
	rm -rf "$$tmp"; exit $$rc

# Helm chart render, selector and probe tests — mirrors the `chart-tests` CI
# job. Needs helm and Python 3 with PyYAML on PATH.
chart-test:
	bash charts/order-management/tests/render_test.sh
	python3 charts/order-management/tests/test_service_selectors.py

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
