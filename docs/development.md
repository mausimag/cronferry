# Development

## Prerequisites

- Rust 1.94.1 or newer and Docker Compose v2.
- A local `.env` created from `.env.example`, with a random API key. Preserve your local `.env` and database; tests use isolated disposable databases.
- SQLx CLI 0.9.1 for preparing and checking query metadata.

```sh
cargo install sqlx-cli --version 0.9.1 --no-default-features --features rustls,postgres
```

## CLI and development commands

The binary supports `serve` (the default) and `migrate`. Migrations can run without starting the HTTP API or scheduler:

```sh
cargo run --locked --bin cronferry -- migrate
cargo run --locked --bin cronferry -- serve
```

The Makefile wraps common commands:

| Command | Database | Purpose and expected duration |
| --- | --- | --- |
| `make build` | No | Locked debug build |
| `make run` | Yes | Start API, coordination/scheduler, and executor |
| `make test-server` | No | Start the local HTTP test server on `127.0.0.1:9090` |
| `make migrate` | Yes | Apply embedded migrations without serving requests |
| `make fmt` | No | Check Rust formatting |
| `make lint` | No | Run Clippy on all targets with warnings denied using offline SQLx metadata |
| `make docs` | No | Build Rustdoc with warnings denied (~1s warm) |
| `make verify` | No | Format, lint, docs, and example tests (~2s warm) |
| `make test` | Yes | Unit, API, security, OpenAPI, process, and example tests serial (111 passed, 5 ignored when warm) |
| `make test-distributed` | Yes | All 32 tests in `tests/scheduler_processes.rs`, 27 runnable serial (history, membership, leadership, recovery, contention, scale-in, rollback, CLI/OTEL) |
| `make sqlx-prepare` | Yes | Refresh SQLx query metadata against a migrated disposable database |
| `make sqlx-prepare-check` | Yes | Verify committed SQLx metadata |
| `make bench` | No | Optimized Criterion CPU microbenchmarks (~20s warm; see [benchmarks](benchmarks.md)) |
| `make bench-integration` | Yes | One release-mode synthetic HTTP workload against a temporary PostgreSQL container |
| `make bench-matrix` | Yes | Repeatable burst, spread, idle, and scale measurements; see [measurements](measurements.md) |
| `make image` | No | Build the local OCI image |
| `make release-check` | Yes | `verify`, normal `test`, and SQLx metadata checks (~3–4 minutes warm) |

Cargo uses the checked-in SQLx metadata in `.sqlx/` by default. This lets `cargo run` compile against an empty database and apply migrations on startup. To check queries against a running, migrated database, use `SQLX_OFFLINE=false cargo check`. Refresh metadata with `make sqlx-prepare` after changing typed queries or the schema. CI checks metadata drift.

Embedded migrations are compiled by `sqlx::migrate!()`. The root `build.rs` emits `cargo:rerun-if-changed=migrations`, so adding or editing a migration rebuilds the binary; the container build copies `build.rs` as an input. Before release, there is one initial migration for fresh databases: there is no upgrade path and old SQLx migration checksums are rejected. Never reset the maintainer's local database; use disposable databases for migration experiments.

Clippy policy is configured in `Cargo.toml` under `[lints.clippy]`: `unwrap_used`, `dbg_macro`, `todo`, and `unimplemented` are denied. `clippy.toml` allows `.unwrap()` in tests while production code must not introduce new panic paths; integration-test helper functions carry a test-only `cfg_attr(test, allow(clippy::unwrap_used))` exception because Clippy does not classify them as test functions. Run `make lint` for all targets with warnings denied.

## Tests

The tests use isolated PostgreSQL databases and local ephemeral HTTP endpoints. They cover flat job CRUD and legacy payload rejection, five/six-field cron parsing and deterministic `H` vectors, DST, leader election and fencing, snapshot reloads, promotions without backfill, request snapshot isolation, manual triggers on workers, execution history pagination, retries, leases, shutdown, clock and time zone behavior, and secret redaction. Run with PostgreSQL reachable through `DATABASE_URL`:

```sh
make test
```

See the [testing guide](testing.md) for setup, suite selection, fault scenarios, expected outcomes, cleanup, and troubleshooting. Test contributor rules live in [tests/AGENTS.md](../tests/AGENTS.md). CI runs Rust checks, Rustdoc, the same serial test command as `make test`, SQLx metadata verification, and builds the Linux container on native amd64 and arm64 runners in parallel. Each architecture has its own build cache and a 30-minute job timeout.
