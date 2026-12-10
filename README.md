<img align="left" height="50px" style="margin-right: 10px;" src="web/public/favicon.svg">
<h1>clickhouse-movoor</h1>


`clickhouse-movoor` watches ClickHouse MergeTree partitions across configured
physical nodes and moves cold partitions to a configured ClickHouse disk.

It is a long-running operator with:

- an embedded UI and JSON API on `frontend.addr` (`/api/v1`)
- health and Prometheus endpoints on `healthCheckAddr` and `metricsAddr`
- optional OTLP tracing
- tiering modes: `off`, `plan`, and `enforce`

Movoor does not create ClickHouse disks or storage policies. Create them in
ClickHouse first, then set `targetDisk` to the disk name reported by
`system.parts.disk_name`.

## Getting Started

Start from the example config:

```sh
cp config.example.yaml config.yaml
$EDITOR config.yaml
pnpm install
make build WEB=1
./build/bin/clickhouse-movoor --config config.yaml
```

Open `http://localhost:8080` when `frontend.enabled` is true.

If `--config` is omitted, movoor looks for
`~/.clickhouse-movoor/config.yaml`.

Rules that matter:

- `clickhouse.nodes[]` must be physical ClickHouse servers using native
  `clickhouse://` DSNs.
- Do not use load-balanced or comma-separated failover DSNs; movoor keeps node
  identity in plans and API responses.
- A watch without `tier:` is observe-only.
- A watch with `tier:` can be planned or enforced, depending on its effective
  mode.

Minimal tiered watch:

```yaml
tiering:
  mode: plan
  interval: 5m
  defaults:
    targetDisk: s3_cache

watches:
  - database: default
    table: events_local
    tier:
      age:
        basis: partitionTime
        olderThan: 35d
```

See `config.example.yaml` for all safety limits, age modes, optimize settings,
and resplit behavior.

## Dev Fixture

Run the local 2-shard, 2-replica ClickHouse fixture:

```sh
pnpm install
make fixture-up
make run WEB=1 CONFIG=dev/clickhouse-2s2r/movoor.config.yaml
```

Open `http://localhost:8080`.

Useful local endpoints:

- UI/API: `http://localhost:8080`
- health: `http://localhost:8081/healthz`
- metrics: `http://localhost:9090/metrics`
- RustFS (S3) console: `http://localhost:9011/rustfs/console/` (`movoor` / `movoorsecret`)

Reset the fixture:

```sh
make fixture-down
```

## Commands

Run `pnpm install` at the repo root first, and
`pnpm --dir web exec playwright install --only-shell chromium` once for the
web story tests. `make help` lists every target.

```sh
make build WEB=1        # build the UI and the binary into build/bin (WEB=0 embeds a placeholder UI)
make run CONFIG=...     # build and run with a config (default ./config.yaml)
make lint test          # Go, web and API spec; lint-go/test-go or lint-web/test-web for one side
make generate           # regenerate api/rest and web/src/api from api/openapi.yaml
make test-integration   # start dev/clickhouse-2s2r and run the ClickHouse-backed tests
make check              # lint, generate-check, test, govulncheck, tidy-check
make audit              # check, integration tests and the goreleaser config check
make image              # build the container image
```

Toolchain versions are pinned in `go.mod`, `.tool-versions`, the root
`package.json` (`packageManager` for pnpm, `devEngines` for Node) and the
`Dockerfile`; [AGENTS.md](AGENTS.md) lists every place each one appears.
