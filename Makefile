SHELL := /bin/bash

ifneq ($(wildcard .env),)
  include .env
  export
endif

GOLANGCI_VERSION    := v2.16.0
GOVULNCHECK_VERSION := v1.11.0
GOARCHLINT_VERSION   := v1.15.0
HADOLINT_VERSION    := v2.12.0
TRIVY_VERSION       := 0.71.2
KUBECONFORM_VERSION := 0.8.0
ACTIONLINT_VERSION  := v1.7.12
OASDIFF_VERSION     := v1.32.1

TOOLS_DIR    := .tools
BIN_DIR      := bin
COVERAGE_DIR := .coverage
MODULE       := github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway

GOLANGCI    := $(TOOLS_DIR)/golangci-lint
GOVULNCHECK := $(TOOLS_DIR)/govulncheck
GOARCHLINT  := $(TOOLS_DIR)/go-arch-lint
HADOLINT    := $(TOOLS_DIR)/hadolint
TRIVY       := $(TOOLS_DIR)/trivy
KUBECONFORM := $(TOOLS_DIR)/kubeconform
ACTIONLINT  := $(TOOLS_DIR)/actionlint
OASDIFF     := $(TOOLS_DIR)/oasdiff
HELM        ?= helm

BUILD_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS       := -X main.version=$(BUILD_VERSION)

COVER_PROFILE   := $(COVERAGE_DIR)/coverage.out
COVER_HTML      := $(COVERAGE_DIR)/coverage.html
COVER_THRESHOLD := 97

# internal/observability keeps the error-wrapping branches of the telemetry
# initialisation, which fail only when a platform library refuses its own identity.
# cmd/server keeps main itself (it exits the process), and the logger, telemetry,
# Valkey close and listener shutdown failures, which no test can provoke.
COVER_PKG_FLOORS := internal/observability:90 cmd/server:85

.PHONY: test-integration merge-coverage helm-lint helm-test helm-policy-check helm-namespace-check helm-authz-check lint-workflows pin-base-images metrics-lint metrics-inventory all tools setup install-hooks build dev test test-ci \
        cover cover-func cover-html cover-check cover-check-pkg \
        tidy fmt-check fix check lint lint-fix arch-lint platform-guards vuln \
        docker-build docker-lint docker-trivy docker-check smoke-test fuzz hurl fuzz-api fuzz-internal-api blackbox blackbox-up blackbox-down alerts-test contract-breaking \
        clean help

all: build

## setup: Copy .env.example -> .env (if missing) and install git hooks
setup:
	@[ -f .env ] || cp .env.example .env
	@$(MAKE) install-hooks

## install-hooks: Install .githooks/pre-commit and pre-push into .git/hooks
install-hooks:
	@mkdir -p .git/hooks
	@for hook in pre-commit pre-push; do \
		cp .githooks/$$hook .git/hooks/$$hook && chmod +x .git/hooks/$$hook; \
	done
	@echo "✓ Installed git hooks (pre-commit, pre-push)"

## tools: Install dev tooling into .tools/
tools:
	@mkdir -p $(TOOLS_DIR)
	@curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/HEAD/install.sh \
		| sh -s -- -b $(PWD)/$(TOOLS_DIR) $(GOLANGCI_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/fe3dback/go-arch-lint@$(GOARCHLINT_VERSION)
	@OS=$$(uname -s); ARCH=$$(uname -m); \
	if [ "$$OS" = "Darwin" ]; then \
	    if command -v brew >/dev/null 2>&1; then \
	        brew install hadolint >/dev/null && cp "$$(brew --prefix)/bin/hadolint" $(TOOLS_DIR)/hadolint; \
	    else \
	        echo "hadolint: brew not found on macOS — install manually: brew install hadolint"; exit 1; \
	    fi; \
	else \
	    curl -sLo $(TOOLS_DIR)/hadolint \
	      "https://github.com/hadolint/hadolint/releases/download/$(HADOLINT_VERSION)/hadolint-$$OS-$$ARCH" && \
	    chmod +x $(TOOLS_DIR)/hadolint; \
	fi
	@OS=$$(uname -s); ARCH=$$(uname -m); \
	if [ "$$OS" = "Darwin" ] && [ "$$ARCH" = "arm64" ]; then TRIVY_OS_ARCH="macOS-ARM64"; \
	elif [ "$$OS" = "Darwin" ]; then TRIVY_OS_ARCH="macOS-64bit"; \
	elif [ "$$ARCH" = "aarch64" ] || [ "$$ARCH" = "arm64" ]; then TRIVY_OS_ARCH="Linux-ARM64"; \
	else TRIVY_OS_ARCH="Linux-64bit"; fi; \
	curl -sLo /tmp/trivy.tar.gz \
	  "https://github.com/aquasecurity/trivy/releases/download/v$(TRIVY_VERSION)/trivy_$(TRIVY_VERSION)_$$TRIVY_OS_ARCH.tar.gz" && \
	tar -xzf /tmp/trivy.tar.gz -C $(TOOLS_DIR) trivy && rm /tmp/trivy.tar.gz
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/oasdiff/oasdiff@$(OASDIFF_VERSION)
	@OS=$$(uname -s | tr '[:upper:]' '[:lower:]'); ARCH=$$(uname -m); \
	if [ "$$ARCH" = "aarch64" ]; then ARCH="arm64"; fi; \
	if [ "$$ARCH" = "x86_64" ]; then ARCH="amd64"; fi; \
	curl -sLo /tmp/kubeconform.tar.gz \
	  "https://github.com/yannh/kubeconform/releases/download/v$(KUBECONFORM_VERSION)/kubeconform-$$OS-$$ARCH.tar.gz" && \
	tar -xzf /tmp/kubeconform.tar.gz -C $(TOOLS_DIR) kubeconform && rm /tmp/kubeconform.tar.gz
	@echo "✓ tools installed to $(TOOLS_DIR)/"

## build: Compile the server binary to bin/
build:
	@mkdir -p $(BIN_DIR)
	go build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/workflow-stream-gateway ./cmd/server
	@echo "✓ binary: $(BIN_DIR)/workflow-stream-gateway"

## dev: Run the service locally (requires .env populated, or docker-compose's Valkey)
dev:
	go run ./cmd/server

## test: Run unit tests with race detector and coverage
test:
	@mkdir -p $(COVERAGE_DIR)
	go test -race -count=1 \
	    -coverpkg=./internal/...,./cmd/... \
	    -coverprofile=$(COVERAGE_DIR)/unit.out -covermode=atomic \
	    ./internal/... ./cmd/... ./test/monitoring/...
	@go tool cover -func=$(COVERAGE_DIR)/unit.out | awk '/^total:/{print "total:", $$NF}'

## test-integration: Run integration tests; containers start through testcontainers-go
test-integration:
	@mkdir -p $(COVERAGE_DIR)
	TESTCONTAINERS_RYUK_DISABLED=true \
	go test -race -count=1 -tags integration \
	    -coverpkg=./internal/...,./cmd/... \
	    -coverprofile=$(COVERAGE_DIR)/integration.out -covermode=atomic \
	    ./test/integration/... ./cmd/... ./internal/...

## fuzz: Fuzz every parser of untrusted input for FUZZTIME each (default 1m); the seed inputs run in every `make test`
FUZZTIME ?= 1m
fuzz:
	go test -run '^$$' -fuzz '^FuzzDecodeCursor_' -fuzztime $(FUZZTIME) ./internal/usecase/
	go test -run '^$$' -fuzz '^FuzzCompareStreamIDs_' -fuzztime $(FUZZTIME) ./internal/usecase/
	go test -run '^$$' -fuzz '^FuzzResolveTarget_' -fuzztime $(FUZZTIME) ./internal/usecase/
	go test -run '^$$' -fuzz '^FuzzCallerFromClientCert_' -fuzztime $(FUZZTIME) ./internal/adapter/inbound/http/
	go test -run '^$$' -fuzz '^FuzzDataFields_' -fuzztime $(FUZZTIME) ./internal/adapter/inbound/http/
	go test -run '^$$' -fuzz '^FuzzSplitDepartments_' -fuzztime $(FUZZTIME) ./internal/adapter/inbound/http/
	go test -run '^$$' -fuzz '^FuzzLoad_' -fuzztime $(FUZZTIME) ./internal/adapter/outbound/routingfile/

API_BASE          ?= http://localhost:8080
SCENARIO_TENANT   ?= 00000000-0000-4000-8000-0000000000a1
SCENARIO_USER     ?= 00000000-0000-4000-8000-0000000000b1
SCENARIO_DEPT     ?= 00000000-0000-4000-8000-0000000000c1
SCHEMATHESIS_VERSION := 4.33.2
FUZZ_SEED         ?= 1

## blackbox-up: Start the black-box stack (the compose Valkey and the gateway built from this checkout)
blackbox-up:
	@bash .github/scripts/blackbox-stack.sh up

## blackbox-down: Stop the black-box stack
blackbox-down:
	@bash .github/scripts/blackbox-stack.sh down

## blackbox: Start the stack, run hurl, fuzz-api and fuzz-internal-api against it, stop it
blackbox:
	@trap '$(MAKE) --no-print-directory blackbox-down' EXIT; \
	$(MAKE) --no-print-directory blackbox-up && \
	$(MAKE) --no-print-directory hurl && \
	$(MAKE) --no-print-directory fuzz-api && \
	$(MAKE) --no-print-directory fuzz-internal-api

## hurl: Run the Hurl scenarios in test/hurl against a running local stack with CALLER_IDENTITY_CHECK=false (needs hurl: brew install hurl)
hurl:
	@command -v hurl >/dev/null || { echo "hurl is not installed: brew install hurl"; exit 1; }
	hurl --test --jobs 1 --variable host=$(API_BASE) --variable tenant=$(SCENARIO_TENANT) \
	    --variable user=$(SCENARIO_USER) --variable department=$(SCENARIO_DEPT) \
	    --variable run=$$(date +%s) test/hurl/*.hurl

## fuzz-api: Fuzz the ticket and stream routes of the spec with Schemathesis against a running local stack (needs uv)
fuzz-api:
	@command -v uvx >/dev/null || { echo "uv is not installed: brew install uv"; exit 1; }
	@mkdir -p $(COVERAGE_DIR)/schemathesis
	uvx --from schemathesis==$(SCHEMATHESIS_VERSION) schemathesis run docs/swagger/openapi.yaml \
	    --url $(API_BASE) --include-path-regex '^/(api/v1/stream|healthz|readyz)' \
	    -H 'x-tenant-id: $(SCENARIO_TENANT)' -H 'x-user-id: $(SCENARIO_USER)' -H 'x-tenant-roles: member' \
	    --max-examples 50 --workers 1 --seed $(FUZZ_SEED) --generation-deterministic \
	    --report junit --report-dir $(COVERAGE_DIR)/schemathesis

## fuzz-internal-api: Fuzz the internal events route as the system caller against a running local stack with CALLER_IDENTITY_CHECK=false; it writes events (needs uv)
fuzz-internal-api:
	@command -v uvx >/dev/null || { echo "uv is not installed: brew install uv"; exit 1; }
	@mkdir -p $(COVERAGE_DIR)/schemathesis
	uvx --from schemathesis==$(SCHEMATHESIS_VERSION) schemathesis run docs/swagger/openapi.yaml \
	    --url $(API_BASE) --include-path-regex '^/api/v1/internal/' \
	    -H 'x-user-id: iam-system' -H 'x-tenant-roles: iam-system' \
	    --max-examples 100 --workers 1 --seed $(FUZZ_SEED) --generation-deterministic \
	    --report junit --report-dir $(COVERAGE_DIR)/schemathesis

## merge-coverage: Merge the unit and integration profiles into coverage.out
merge-coverage:
	@python3 .github/scripts/merge_coverage.py $(COVERAGE_DIR)/unit.out $(COVERAGE_DIR)/integration.out | grep -v "/obstest/" > $(COVER_PROFILE)
	@echo "✓ $(COVER_PROFILE) merged from unit + integration suites"

## test-ci: Run unit and integration suites with merged coverage
test-ci: test test-integration merge-coverage
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total:", $$NF}'

## cover: Print total coverage from the last test-ci run
cover:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total:", $$NF}'

## cover-func: Print per-function coverage breakdown
cover-func:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@go tool cover -func=$(COVER_PROFILE)

## cover-html: Open an HTML coverage report
cover-html:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	go tool cover -html=$(COVER_PROFILE) -o $(COVER_HTML)
	@open $(COVER_HTML) 2>/dev/null || xdg-open $(COVER_HTML) 2>/dev/null || true

## cover-check-pkg: Per-package coverage gate — each package must meet its floor (run 'make test-ci' first)
cover-check-pkg:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@awk \
	  -v module="$(MODULE)/" \
	  -v floors="$(subst \,,$(COVER_PKG_FLOORS))" \
	  -v global="$(COVER_THRESHOLD)" \
	  'BEGIN { \
	    n=split(floors,pairs," "); \
	    for(i=1;i<=n;i++){split(pairs[i],kv,":");thresh[kv[1]]=kv[2]+0} \
	  } \
	  /^mode:/{next} \
	  { \
	    key=$$1; stmts=$$2+0; count=$$3+0; \
	    blk_stmts[key]=stmts; blk_count[key]+=count; \
	    path=key; sub(/:.*$$/,"",path); sub(module,"",path); sub(/\/[^\/]+$$/,"",path); \
	    blk_pkg[key]=path \
	  } \
	  END { \
	    for(key in blk_stmts){ \
	      pkg=blk_pkg[key]; \
	      tot[pkg]+=blk_stmts[key]; \
	      if(blk_count[key]>0) cov[pkg]+=blk_stmts[key] \
	    } \
	    fail=0; \
	    for(pkg in tot){ \
	      if(tot[pkg]==0)continue; \
	      pct=cov[pkg]*100/tot[pkg]; \
	      floor=(pkg in thresh)?thresh[pkg]:global; \
	      if(pct<floor){printf "✗  %-58s %5.1f%% (need %d%%)\n",pkg,pct,floor; fail=1} \
	      else{printf "✓  %-58s %5.1f%%\n",pkg,pct} \
	    } \
	    exit fail \
	  }' $(COVER_PROFILE)

## cover-check: Per-package coverage gate (runs the unit suite automatically)
cover-check: test-ci cover-check-pkg
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total (informational):", $$NF}'
	@echo "✓ coverage ok"

## tidy: Run go mod tidy
tidy:
	go mod tidy

## fmt-check: Verify gofmt formatting (read-only)
fmt-check:
	@files=$$(gofmt -l cmd/ internal/); if [ -n "$$files" ]; then echo "gofmt violations (run 'make fix'):"; echo "$$files"; exit 1; fi

## fix: Auto-fix formatting and lint issues
fix:
	gofmt -w cmd/ internal/
	$(GOLANGCI) run --fix ./...

## check: Full local CI pass — fmt, lint, arch-lint, vet, coverage-gated tests
check:
	@$(MAKE) fmt-check
	$(GOLANGCI) run --build-tags=integration ./...
	$(GOARCHLINT) check --project-path .
	go vet ./cmd/... ./internal/...
	@$(MAKE) platform-guards
	@$(MAKE) metrics-lint
	@$(MAKE) helm-lint
	@$(MAKE) alerts-test
	@$(MAKE) design-sync-check-test
	@$(MAKE) cover-check
	@echo "✓ all checks passed"

## lint: Run golangci-lint (read-only)
lint:
	$(GOLANGCI) run ./...

## lint-fix: Run golangci-lint with auto-fix
lint-fix:
	$(GOLANGCI) run --fix ./...

## arch-lint: Enforce the domain/usecase/adapter/cmd import-direction rules
arch-lint:
	$(GOARCHLINT) check --project-path .

## platform-guards: Source scans that keep the service off any database and its events on platform-events (complements the depguard lint rules)
platform-guards:
	@bash .github/scripts/check-database-access.sh
	@bash .github/scripts/check-events-platform.sh

## metrics-lint: Observability standard: collector naming, metricslint on a real scrape, alert and doc references, inventory drift
metrics-lint:
	@bash .github/scripts/check-metric-naming.sh
	@bash .github/scripts/metricslint.sh

## metrics-inventory: Regenerate docs/observability/metric-registry.md from the registry and a real scrape
metrics-inventory:
	@METRICS_INVENTORY_WRITE=1 bash .github/scripts/metricslint.sh

## lint-workflows: Lint GitHub Actions workflow YAML
lint-workflows:
	$(ACTIONLINT)

HELM_LINT_VALUES := --set env.VALKEY_ADDR=valkey:6379 \
	  --set-string secretValues.VALKEY_PASSWORD=placeholder \
	  --set prometheusRule.enabled=true

## helm-lint: Lint the Helm chart and validate its rendered manifests against the Kubernetes API schema
helm-lint:
	$(HELM) lint deploy/helm $(HELM_LINT_VALUES)
	@mkdir -p $(TOOLS_DIR)
	$(HELM) template deploy/helm $(HELM_LINT_VALUES) > $(TOOLS_DIR)/helm-rendered.yaml
	$(KUBECONFORM) -strict -skip PrometheusRule,ServiceMonitor,HTTPRoute,SecurityPolicy,AuthorizationPolicy $(TOOLS_DIR)/helm-rendered.yaml
	@$(MAKE) helm-policy-check
	@$(MAKE) helm-namespace-check
	@$(MAKE) helm-authz-check
	@$(MAKE) helm-test
	@echo "✓ helm chart valid"

## helm-namespace-check: The NetworkPolicy admits the platform's `gateway` namespace for the API and `observability` for the scrape
helm-namespace-check:
	@np="$$($(HELM) template x deploy/helm $(HELM_LINT_VALUES) -s templates/networkpolicy.yaml)"; \
	for ns in gateway observability; do \
		echo "$$np" | grep -q "kubernetes.io/metadata.name: $$ns$$" \
			|| { echo "helm-namespace-check: the NetworkPolicy does not select the $$ns namespace"; exit 1; }; \
	done; \
	! echo "$$np" | grep -qE "kubernetes.io/metadata.name: (envoy-gateway-system|monitoring)$$" \
		|| { echo "helm-namespace-check: the NetworkPolicy still selects a pre-rename namespace"; exit 1; }

## helm-policy-check: The ticket route merges with the gateway's auth policy; the stream route replaces it (its ticket is the only credential)
helm-policy-check:
	@render() { $(HELM) template x deploy/helm $(HELM_LINT_VALUES) --set ingress.enabled=true --set ingress.gateway.name=gw \
		--set ingress.securityPolicy.enabled=true --set ingress.securityPolicy.cors.enabled=true \
		--set ingress.securityPolicy.cors.allowOrigins[0]=https://app.example.com "$$@"; }; \
	render -s templates/securitypolicy-tickets.yaml | grep -q "mergeType: StrategicMerge" \
		|| { echo "helm-policy-check: the ticket route's policy must merge with the gateway's, or it loses JWT validation and the identity headers"; exit 1; }; \
	render -s templates/securitypolicy-tickets.yaml | grep -q "name: workflow-stream-gateway-tickets" \
		|| { echo "helm-policy-check: the ticket policy must target the ticket route"; exit 1; }; \
	render -s templates/securitypolicy.yaml | grep -q "name: workflow-stream-gateway-stream" \
		|| { echo "helm-policy-check: the stream policy must target the stream route"; exit 1; }; \
	! render -s templates/securitypolicy.yaml | grep -q "mergeType" \
		|| { echo "helm-policy-check: the stream route's policy must replace the gateway's; the ticket is its only credential"; exit 1; }; \
	$(HELM) template x deploy/helm $(HELM_LINT_VALUES) --set ingress.enabled=true --set ingress.gateway.name=gw -s templates/securitypolicy.yaml | grep -q "name: workflow-stream-gateway-stream" \
		|| { echo "helm-policy-check: the stream route's policy must render whenever the route is exposed, with or without CORS; without it the route stays behind the gateway's JWT and every browser connection is refused"; exit 1; }; \
	render -s templates/httproute.yaml | awk '/^kind: HTTPRoute/{n++} /request: 0s/{if (n==2) f=1} END{exit !f}' \
		|| { echo "helm-policy-check: the stream route must set timeouts.request 0s, or the gateway's default 15s request timeout cuts every stream"; exit 1; }; \
	[ "$$(render -s templates/httproute.yaml | grep -c 'request: 0s')" = 1 ] \
		|| { echo "helm-policy-check: only the stream route may disable its request timeout"; exit 1; }; \
	[ "$$(render -s templates/httproute.yaml | grep -c '^kind: HTTPRoute')" = 2 ] \
		|| { echo "helm-policy-check: the ticket and stream paths need separate routes so each carries its own policy"; exit 1; }

## contract-breaking: Report (never fail on) the breaking changes docs/swagger/openapi.yaml makes against CONTRACT_BASE_REF (default origin/main)
contract-breaking:
	@OASDIFF=$(OASDIFF) bash .github/scripts/contract-breaking.sh

## alerts-test: Unit-test every alert rule the chart renders with promtool (a local promtool, else the Prometheus image)
PROMTOOL_IMAGE ?= prom/prometheus:v3.7.3
alerts-test:
	@mkdir -p $(COVERAGE_DIR)/alerts
	@$(HELM) template x deploy/helm $(HELM_LINT_VALUES) -s templates/prometheusrule.yaml \
		| awk 'f{sub(/^  /,""); print} /^spec:/{f=1}' > $(COVERAGE_DIR)/alerts/rules.yml
	@cp test/monitoring/alerts.test.yml $(COVERAGE_DIR)/alerts/alerts.test.yml
	@if command -v promtool >/dev/null 2>&1; then cd $(COVERAGE_DIR)/alerts && promtool test rules alerts.test.yml; \
	else docker run --rm --entrypoint promtool -v "$(CURDIR)/$(COVERAGE_DIR)/alerts:/rules:ro" -w /rules \
		$(PROMTOOL_IMAGE) test rules alerts.test.yml; fi

## helm-test: Decode the rendered policy and names and check them against the router (needs helm)
helm-test:
	go test -count=1 ./test/chart/...

## helm-authz-check: The AuthorizationPolicy admits only the named event consumers on the internal routes and renders only when enabled
helm-authz-check:
	@render() { $(HELM) template x deploy/helm $(HELM_LINT_VALUES) -s templates/authorizationpolicy.yaml "$$@"; }; \
	render | grep -q 'sa/workflow-events-consumer' \
		|| { echo "helm-authz-check: the AuthorizationPolicy does not name the event consumer on the internal routes"; exit 1; }; \
	render | grep -q 'notPaths' \
		|| { echo "helm-authz-check: the AuthorizationPolicy must admit every caller outside /api/v1/internal/*, or gateway traffic is refused"; exit 1; }; \
	if render --set env.APP_ENV=dev --set authorizationPolicy.enabled=false > /dev/null 2>&1; then \
		echo "helm-authz-check: authorizationPolicy.enabled=false still renders the AuthorizationPolicy"; exit 1; fi; \
	if render --set authorizationPolicy.enabled=false > /dev/null 2>&1; then \
		echo "helm-authz-check: a prod render with authorizationPolicy.enabled=false is not refused"; exit 1; fi

## pin-base-images: Resolve current digests for the Dockerfile base images and pin them
pin-base-images:
	@GOLANG_DIGEST=$$(docker buildx imagetools inspect golang:1.27-alpine | awk '/^Digest:/{print $$2; exit}'); \
	DISTROLESS_DIGEST=$$(docker buildx imagetools inspect gcr.io/distroless/static-debian12:nonroot | awk '/^Digest:/{print $$2; exit}'); \
	sed -E -i.bak "s|^(FROM golang:1\.27-alpine)(@sha256:[0-9a-f]+)?( AS [A-Za-z0-9_-]+)?|\\1@$$GOLANG_DIGEST\\3|" Dockerfile; \
	sed -E -i.bak "s|^(FROM gcr\.io/distroless/static-debian12:nonroot)(@sha256:[0-9a-f]+)?( AS [A-Za-z0-9_-]+)?|\\1@$$DISTROLESS_DIGEST\\3|" Dockerfile; \
	rm -f Dockerfile.bak; \
	echo "Pinned base images"

## vuln: Run govulncheck against dependencies
vuln:
	$(GOVULNCHECK) ./...

IMAGE_TAG ?= local

## docker-build: Build the workflow-stream-gateway container image (requires GO_PRIVATE_TOKEN in env)
docker-build:
	docker buildx build \
	  --secret id=go_private_token,env=GO_PRIVATE_TOKEN \
	  --build-arg BUILD_VERSION=$(IMAGE_TAG) \
	  --load \
	  -t workflow-stream-gateway:$(IMAGE_TAG) .

## docker-lint: Lint the Dockerfile with hadolint
docker-lint:
	$(HADOLINT) --config .hadolint.yaml Dockerfile
	@.github/scripts/dockerfile-credentials-check.sh

## docker-trivy: Scan source and dependencies for HIGH/CRITICAL CVEs
docker-trivy:
	$(TRIVY) fs . --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1

## smoke-test: Build the image and check it end to end against a real Valkey (requires GO_PRIVATE_TOKEN in env)
smoke-test:
	bash .github/scripts/smoke-test.sh

## docker-check: Dockerfile lint + dependency CVE scan (no image build required)
docker-check: docker-lint docker-trivy
	@echo "✓ all container checks passed"

## clean: Remove build and coverage artifacts
clean:
	rm -rf $(BIN_DIR) $(COVERAGE_DIR)

## help: Show this help
help:
	@grep -E '^## ' Makefile | sed 's/## /  /'

.PHONY: design-sync-check design-sync-check-test

## design-sync-check: Fail if a document kept in the design repository too differs (DESIGN_DIR=<checkout> reads it locally, else GH_TOKEN reads Haroon-BCBP/design)
design-sync-check:
	@.github/scripts/design-sync-check.sh

## design-sync-check-test: Test the design-sync-check script against throwaway directories
design-sync-check-test:
	@.github/scripts/design-sync-check_test.sh
