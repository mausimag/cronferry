# CronFerry — AGENTS.md

## Project

CronFerry is a self-hosted HTTP cron scheduler written in Rust. One PostgreSQL-elected master performs scheduled inserts; every replica, including the master, serves the API and executes HTTP. There is one deployment mode, with no alternate scheduler, fixed successor, broker, peer RPC, LISTEN/NOTIFY, or persistent schedule cursor. The service uses Tokio, Axum, Reqwest with Rustls, SQLx, and OpenTelemetry.

Keep code, documentation, API fields, and commit messages in English. Communicate with the maintainer in Portuguese and explain relevant Rust concepts when implementing changes.

## Development commands

Create `.env` from `.env.example` and start PostgreSQL with `docker compose up -d --wait` before running database tests.

| Command | Purpose |
| --- | --- |
| `make migrate` | Apply embedded migrations |
| `make run` | Start the service |
| `make build` | Build the binaries |
| `make fmt` | Check Rust formatting |
| `make lint` | Run Clippy with warnings denied on all targets |
| `make docs` | Build Rustdoc with warnings denied |
| `make verify` | Run formatting, lint, docs, and example tests without PostgreSQL |
| `make test` | Run normal unit and PostgreSQL integration tests serial |
| `make test-distributed` | Run the competing-process suite serial |
| `make test-faults` | Run selected ignored failure scenarios |
| `make test-soak` | Run explicit long wall-clock soaks |
| `make sqlx-prepare` | Refresh SQLx offline query metadata after schema or typed query changes |
| `make release-check` | Run verify, normal tests, and SQLx metadata verification |
| `make image` | Build the application container |

See [docs/development.md](docs/development.md) for command durations and database requirements, [docs/testing.md](docs/testing.md) for setup and suite selection, and [tests/AGENTS.md](tests/AGENTS.md) for test contributor rules.

## Change-to-check matrix

| Change | Required checks |
| --- | --- |
| API handler, request/response schema, validation, or auth | `make verify`; `make test` (`tests/api_contract.rs`, `tests/api_security.rs`, `tests/openapi.rs`); `make docs` |
| SQLx typed query, migration, or schema | Disposable database + `make migrate`; refresh metadata with `make sqlx-prepare`; `make release-check`; verify migration-only rebuild with `build.rs` |
| Scheduler snapshot, cron, leadership, or fencing | `make test`; relevant `make test-distributed` or ignored group test under `tests/scheduler_processes/`; `make test-faults` for failover/fault changes |
| Executor delivery, retry, lease, or shutdown | `make test`; recovery/scale-in/contention process tests; `make test-faults` for fault behavior; check ambiguous outcomes remain `unknown`/`interrupted` |
| Telemetry, metrics, or logging | `make verify`; `make test` (`invalid_otel_exporter_does_not_prevent_api_startup`, `unavailable_otel_collector_does_not_stop_api_requests`); `make docs` |
| Example `http_test_server` or `Makefile` demo target | `cargo test --locked --example http_test_server -- --test-threads=1` and `make verify`; keep example outside production API, image, and default Compose services |
| Documentation only | `make docs`; check relative links and anchors manually; `make verify` |

## Repository layout

- `src/api/` — Axum REST API, authentication, and job management.
- `src/scheduler/` — cron parsing, versioned configuration snapshots, master election, and in-memory scheduling.
- `src/executor/` — distributed claims, HTTP delivery, retry, lease recovery, and worker draining.
- `src/db/`, `src/models.rs`, `migrations/`, `.sqlx/` — PostgreSQL access, schema, and offline query metadata.
- `src/config.rs`, `src/telemetry/`, `src/metrics.rs`, `src/validation.rs` — configuration, observability, and input validation.
- `tests/` — PostgreSQL, API security, and independent-process integration tests; see `tests/AGENTS.md` for test rules.
- `docs/` — API, operations, development, testing, and architectural documentation.

## Engineering rules

- Favor idiomatic Rust, direct SQL, cohesive modules, and existing dependencies. Validate new dependency versions and features against upstream documentation.
- Separate logical steps inside functions with blank lines. Keep SQL readable across lines, put chained query bindings on separate lines, and expand multi-statement macro branches and JSON objects. Use Rustfmt as the formatting baseline and review readability independently of Clippy.
- Keep the service cloud-agnostic. PostgreSQL is the only durable coordinator. Avoid extra brokers, distributed caches, peer RPC, and PostgreSQL `LISTEN/NOTIFY`.
- Preserve architectural decisions; discuss changes with significant trade-offs with the maintainer. Update public documentation when behavior changes.
- Register API handlers through `OpenApiRouter` and maintain their OpenAPI operation metadata and typed request/response schemas. Keep documented status codes and authentication requirements consistent with the real handlers.
- The pre-release schema uses one initial migration for fresh databases. Verify on disposable databases only. Never reset the maintainer’s local database. Use additive, compatible migrations once persistent deployments exist.

## Scheduling and execution invariants

- Each job owns one schedule and one HTTP request configuration: URL, method, headers, query parameters, body, timeout, retry policy, and one enabled flag. Jobs with the same URL or schedule remain independent, with distinct names and UUIDs. Do not restore a target collection, target identity, group enqueue, or multi-target API shape.
- Use a singleton PostgreSQL leadership lease with a monotonically increasing epoch. All replicas heartbeat every three seconds. Any replica may acquire an expired ten-second grant atomically. Only the current master runs the scheduler. Losing leadership must not cancel HTTP deliveries.
- On every promotion, including partial failover and full restart, schedule strictly after the database promotion timestamp. Never backfill the gap. Keep scheduling progress in memory. Preserve committed executions and retries.
- Accept five fields (zero seconds) or six fields (seconds first). Resolve standalone H in seconds, minutes and hours with XXH64 over raw job UUID bytes, seeds 0, 1 and 2 respectively, modulo 60, 60 and 24. Preserve the original expression and expose resolved_schedule.
- Only the master loads the scheduling snapshot. Load enabled jobs with their request configuration from a consistent database snapshot. Use a monotonically increasing configuration version, modified atomically with effective configuration changes. Poll every five seconds and keep the last valid snapshot if loading fails.
- Evaluate cron expressions in the configured time zone and store logical scheduled times in UTC. Maintain a min-heap across timer wake-ups; pop and reinsert a job when its cursor advances. Rebuild the heap only for a new configuration snapshot.
- Apply a five-second local backoff to failed materialization without changing the logical scheduled time or blocking other due jobs. Preserve backoff across snapshot reloads for the same job version and occurrence. Pause materialization on database unavailability.
- Guard each scheduled insert in the same transaction with a shared lock on the leadership row through commit. Recheck owner, epoch, lease validity using fresh database time, and the locked job’s version and active state after waits. Enforce uniqueness of `(job_id, scheduled_at)` only for scheduled executions; manual dispatches do not share that uniqueness constraint.
- During continuous leadership, skip occurrences more than ten seconds late and advance directly to the next future occurrence. Explicit manual dispatch queues one fresh execution per active job without changing the scheduled cursor or configuration version; repeated triggers for the same job get distinct execution IDs. Preserve already queued executions and retries across restarts.
- Generate persistent job and execution IDs as UUID v7 in Rust. Validate active job names and enforce their uniqueness in PostgreSQL. Paginate execution history with deterministic offset ordering and `has_more`, without a total count.
- Keep job configuration and execution request snapshots separate. Snapshot the full request configuration on each execution, including manual dispatches; editing a job must not change already queued executions or retries. Never store resolved secrets. Claim work using worker IDs, claim tokens, and renewable leases; release database locks before making HTTP requests.
- Persist retry schedules with the same execution ID and idempotency key. Require current ownership for heartbeat and completion updates. Treat expired leases and ambiguous transport results as unknown; avoid automatic replay of unknown or interrupted attempts.
- Bound HTTP work, queues, payloads, connection pools, and telemetry buffers. Stop accepting claims on shutdown, drain active work within deadlines, and keep abrupt failures recoverable.

## Security and observability

- Authenticate administrative endpoints. Validate schedules, URLs, methods, headers, parameters, request limits, and retry policy. Reject obsolete grouped request payloads instead of silently choosing one endpoint.
- Prevent SSRF and DNS rebinding by validating and pinning outbound addresses. Keep TLS validation enabled and disable unsafe redirects. Allow an explicit private-host wildcard only with a startup warning; keep prohibited special-use addresses blocked and require exact host authorization for secret forwarding.
- Resolve `CRON_VAR_` references only at execution time for authorized destinations. Never return or log resolved secrets or full response bodies.
- Record sanitized outcome, HTTP status, timestamps, and duration. Use `DEBUG` for individual attempts, `WARN` for unknown delivery outcomes, and `ERROR` for operational failures. Keep metric attributes bounded and telemetry export failures isolated from scheduling.
- Preserve liveness, readiness, graceful shutdown, the non-root container, and read-only filesystem compatibility.

## Verification

Run formatting, Clippy, and relevant tests before completing changes. Use real PostgreSQL and controlled HTTP endpoints for correctness-sensitive behavior. Cover CRUD and flat request validation, obsolete payload rejection, one execution per due job, same-schedule jobs and competing promotions and stale masters, scheduled deduplication versus manual dispatch, request snapshot isolation across edits, competing processes, stale configuration, transaction rollback, persistent retries, lease expiry, misfires, DST, security, and graceful shutdown when those areas change.

Performance claims must be backed by measured results.
