# clickhouse-movoor

A long-running controller that observes ClickHouse MergeTree partitions across
configured physical nodes and moves cold partitions onto a configured
ClickHouse target disk. One binary serves the operator UI and a spec-first
JSON API. [README.md](README.md) covers configuration. Before frontend work,
read [web/AGENTS.md](web/AGENTS.md).

## Commands

Run `pnpm install` at the repo root first. `make help` lists every target.

```bash
make lint test          # both sides; lint-go/test-go or lint-web/test-web for one, lint-api for the spec
make generate           # regenerate api/rest and web/src/api from api/openapi.yaml
make check              # lint, generate-check, test, govulncheck, tidy-check
make test-integration   # start dev/clickhouse-2s2r and run the ClickHouse-backed tests
make audit              # check, integration tests, goreleaser config check
make fmt                # gofumpt, goimports, prettier
make run CONFIG=...     # build and run with whatever web/dist holds
make build WEB=1        # build the binary with the real UI embedded
```

- Before finishing, run `make lint-<side> test-<side>` for each side you
  touched. A change to ClickHouse queries also runs `make test-integration`.
- `make generate-check` compares generated code with git, so it fails until
  regenerated code is committed.
- Toolchain pins, each bumped in every place it appears: Go in `go.mod`,
  `.tool-versions` and the `Dockerfile`; golangci-lint in `.tool-versions` and
  CI; goreleaser in `.tool-versions`, which CI and the release read; Node in `package.json` `devEngines.runtime` only (pnpm installs it and
  runs every pnpm command and script with it, `make` included; CI reads it);
  pnpm in `packageManager` and the `Dockerfile`. Images, the Dockerfile
  frontend included, are pinned by tag and digest, actions by commit;
  Dependabot proposes weekly bumps of both, except the Go and pnpm image
  versions, which move with their other pins, and the fixture's ClickHouse
  images, which track the production clusters' version (26.3.66.4: the
  compose file, `verify.sh`, the integration tests' version asserts, and the
  executor's validated version in `applyVersionGate`).
- Run Go through `make`. Run directly, Go needs `GOWORK=off` and a `web/dist`
  for `web/embed.go`: `make web-placeholder` creates a stub. Never commit
  `web/dist`.

## Layout

- `cmd/clickhouse-movoor/main.go`: cobra entry point; builds the logger, loads
  config, constructs and runs the app.
- `movoor.go`: application root (`App`). `New` wires dependencies, `Run`
  starts them and blocks until the context is cancelled. `config.go` loads
  `Config` from YAML.
- One package under `internal/` per concern (`chclient`, `clusterstate`,
  `tiering`, `server`, `opsserver`), started from `App.Run`. A package owns
  its goroutines, takes an injected `*slog.Logger` and returns concrete types;
  each consumer declares the small interface it needs.
- A decision that should be a pure function of its inputs (a policy, a
  planner) can go under `pkg/`. Lint and the boundary test keep `pkg/` free of
  `internal/`, `api/`, `net/http`, `database/sql`, the process clock and
  `rand`: pass time and randomness in.
- To restrict who may import a package, add an entry to `boundaries` in
  `internal/testutil/importguard/boundary_test.go`, and a `depguard` rule in
  `.golangci.yml` when lint-time feedback helps.
- `dev/clickhouse-2s2r`: the docker compose fixture the integration tests and
  local runs use: two shards of two replicas, Keeper, and an S3 store behind
  the `s3_cache` disk. Its `movoor_query_finish` user mirrors the production
  `log_queries_min_type = QUERY_FINISH` profile.

## API

- `api/openapi.yaml` is the source of truth. `api/rest/` (ogen server) and
  `web/src/api/` (hey-api client, types, Zod schemas) are generated from it:
  never edit them; commit them.
- To add or change an operation: edit the spec, run `make generate`, then
  implement it on the handler in `internal/server/handler.go` (the build fails
  until it exists), with a Go test.

## ClickHouse

- Movoor talks to physical nodes, never a load balancer: node identity is part
  of every plan and API response.
- Queries against `system.*` tables run on servers whose logging settings we
  do not control. `system.query_log` may hold only `QueryFinish` and exception
  rows (production pins `log_queries_min_type = QUERY_FINISH`), so never match
  on `QueryStart` alone. A failed or killed ALTER is logged as
  `ExceptionBeforeStart` even after it moved parts, so that type counts too.
  Keep one row per `query_id`, newest first, before any `LIMIT`.
- A move still in flight has `MovePart` rows in `system.part_log` before
  `query_log` has any row for its statement, so the foreign-mover guard
  exempts the partitions of movoor's own in-flight and recently ended legs,
  and flushes both logs on every run: a skipped flush paused production on
  movoor's own moves. The guard's unit tests pin each of these rules.
- `system.part_log` and `system.query_log` sort by `(event_date, event_time)`,
  so a database/table filter prunes nothing. Bound every read by `event_date`
  and `event_time` (`partLogSinceBound`): the minmax indexes on `event_time`
  and `event_time_microseconds` alone left production's guard reading all of
  part_log on every run, and `query_start_time_microseconds` has no index.
  Read part_log evidence through the per-node shared read in
  `partlog_evidence.go` and the guard's MOVE statements through the per-node
  incremental read in `move_statements.go`, never once per watch: a per-watch
  scan of the lookback window cost production hundreds of core-hours per
  hour.
- Observations read `system.tables`, `columns`, `storage_policies`, `parts`,
  `replicas`, `replication_queue`, `mutations` and `merges` through the
  per-node batched read in `system_reads.go`. The executor's pre-flight
  checks and the guard read per call, because safety depends on their
  freshness.
- Compare `*_microseconds` columns through `toDateTime64(?, 6)` with
  `dateTime64MicrosParam`; a source-scan test enforces it.
- Movoor's own statements carry a `movoor-` query ID and a
  `movoor:<instance>` `log_comment`; the foreign-mover guard relies on both.

## Go

- Use the injected logger and its `…Context` methods when a context is in
  scope (sloglint).
- Wrap errors with context: `fmt.Errorf("...: %w", err)`.

## Rules

- Fix lint findings rather than suppressing them. A suppression covers one
  line, names the rule and says why: `//nolint:<linter> // why`,
  `// eslint-disable-next-line <rule> -- why`. Unused ones fail lint.
