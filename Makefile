.DEFAULT_GOAL := help
.PHONY: help build image run check audit lint lint-go lint-web lint-api generate generate-check vuln tidy-check fmt test test-go test-web test-integration fixture-up fixture-down storybook install-frontend build-web web-assets web-placeholder check-release clean

BIN_DIR ?= build/bin
BINARY := clickhouse-movoor
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE ?= $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
# GOWORK=off: never pick up a go.work from a parent directory.
GO := GOWORK=off go
GO_BUILD := GOWORK=off CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)"
CONFIG ?= config.yaml
FIXTURE := dev/clickhouse-2s2r/docker-compose.yml

# `make build` and `make run` embed a placeholder UI unless WEB=1, so Go work
# never waits on the frontend. CI, images and releases build the real one.
WEB ?= 0

## help: list targets
help:
	@sed -n 's/^## //p' $(MAKEFILE_LIST)

## build: compile clickhouse-movoor into build/bin (WEB=1 embeds the real UI)
build: web-assets
	$(GO_BUILD) -o $(BIN_DIR)/$(BINARY) ./cmd/$(BINARY)

## image: build the clickhouse-movoor:local container image (UI embedded)
image:
	docker build -t $(BINARY):local --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg DATE=$(DATE) .

## run: build and start clickhouse-movoor with CONFIG (default config.yaml)
run: build
	$(BIN_DIR)/$(BINARY) --config $(CONFIG)

## check: lint, generated-code check, tests, govulncheck and tidy check
check: lint generate-check test vuln tidy-check

## audit: check, then the ClickHouse integration tests and the release config check
audit: check test-integration check-release

## lint: golangci-lint; eslint, tsc, prettier and knip; Redocly on the spec
lint: lint-go lint-web lint-api

## lint-go: golangci-lint on the Go code
lint-go: web-placeholder
	GOWORK=off golangci-lint run ./...

## lint-web: eslint, tsc, prettier and knip
lint-web: install-frontend
	pnpm --dir web lint
	pnpm --dir web typecheck
	pnpm --dir web format:check
	pnpm knip

## lint-api: Redocly on api/openapi.yaml
lint-api: install-frontend
	pnpm lint:api

## generate: regenerate api/rest (ogen) and web/src/api (hey-api) from api/openapi.yaml
generate: install-frontend
	$(GO) generate ./api/...
	pnpm --dir web generate:api

## generate-check: fail if committed generated code differs from the spec's output
generate-check: generate
	@test -z "$$(git status --porcelain -- api/rest web/src/api)" || \
		{ git status --short -- api/rest web/src/api; echo "generated code is stale: run make generate and commit it"; exit 1; }

## vuln: report known vulnerabilities in the Go dependency graph
vuln: web-placeholder
	$(GO) tool govulncheck ./...

## tidy-check: fail if go.mod or go.sum would change under go mod tidy
tidy-check: web-placeholder
	$(GO) mod tidy -diff
	$(GO) mod verify

## fmt: format Go and web sources
fmt:
	GOWORK=off golangci-lint fmt ./...
	pnpm --dir web format

## test: Go tests, web unit tests, and every story as a browser test
test: test-go test-web

## test-go: Go tests with the race detector, shuffled
test-go: web-placeholder
	$(GO) test -race -shuffle=on ./...

## test-web: web unit tests and every story in Chromium
test-web: install-frontend
	pnpm --dir web test

## test-integration: start the dev/clickhouse-2s2r fixture and run the ClickHouse-backed tests
test-integration: fixture-up web-placeholder
	MOVOOR_CLICKHOUSE_INTEGRATION=1 $(GO) test ./internal/clusterstate ./internal/server ./internal/tiering -count=1 -v

## fixture-up: start the dev/clickhouse-2s2r fixture and wait until it is seeded
fixture-up:
	docker compose -f $(FIXTURE) up -d --wait

## fixture-down: stop the fixture and delete its volumes
fixture-down:
	docker compose -f $(FIXTURE) down -v

## storybook: component explorer on http://localhost:6006
storybook: install-frontend
	pnpm --dir web storybook

## install-frontend: install pinned web dependencies
install-frontend:
	pnpm install --frozen-lockfile

## build-web: build the UI into web/dist
build-web: install-frontend
	pnpm --dir web build

web-assets:
ifeq ($(WEB),1)
	@$(MAKE) --no-print-directory build-web
else
	@$(MAKE) --no-print-directory web-placeholder
endif

## web-placeholder: write a stub web/dist/index.html unless a real UI build is there
web-placeholder:
	@mkdir -p web/dist
	@test -f web/dist/index.html || printf '%s\n' '<!doctype html><html><head><title>clickhouse-movoor</title></head><body><p>UI not built. Run <code>make build WEB=1</code>, or <code>pnpm --dir web dev</code>.</p></body></html>' > web/dist/index.html

## check-release: validate the goreleaser config
check-release:
	goreleaser check -q

## clean: remove build output
clean:
	rm -rf build dist web/dist coverage.out
