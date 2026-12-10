# Contributing to clickhouse-movoor

## Prerequisites

- [Go](https://go.dev/dl/) (the version in `go.mod`)
- [pnpm](https://pnpm.io/) (it installs the Node version the root
  `package.json` pins)
- [golangci-lint](https://golangci-lint.run/welcome/install/) (the version in
  `.tool-versions`)
- Docker with compose, for the ClickHouse integration tests
- [goreleaser](https://goreleaser.com/install/) (optional, for release checks)

## Development Workflow

```sh
pnpm install            # once, at the repo root
pnpm --dir web exec playwright install --only-shell chromium   # once, for story tests
make build WEB=1        # build the UI and binary into build/bin
make lint test          # lint and test Go, web and the API spec
make test-integration   # ClickHouse-backed tests against dev/clickhouse-2s2r
make audit              # everything CI runs
```

[AGENTS.md](AGENTS.md) describes the layout and conventions.

## Pull Request Guidelines

1. Create a feature branch from `master`.
2. Keep changes focused — one concern per PR.
3. Add tests for new functionality.
4. Ensure `make audit` passes before submitting.
5. Use [Conventional Commits](https://www.conventionalcommits.org/): the
   release changelog groups commits by their type.

## Code Style

- Follow the conventions enforced by `golangci-lint` and `.golangci.yml`.
- Use `log/slog` for structured logging.
- Wrap errors with context using `fmt.Errorf` and `%w`.
