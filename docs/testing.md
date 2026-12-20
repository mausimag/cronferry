# Testing

CronFerry tests run against real PostgreSQL and local ephemeral HTTP targets. The normal suite uses isolated databases created by `#[sqlx::test]`; extended targets run selected ignored fault, soak, and benchmark scenarios explicitly.

## Setup

Prerequisites: Rust 1.94.1 or newer, Docker Compose v2, PostgreSQL reachable through `DATABASE_URL`, and enough local ports for ephemeral loopback targets. SQLx CLI 0.9.1 is only needed for `make sqlx-prepare` and `make sqlx-prepare-check`.

From an isolated checkout, create `.env` from `.env.example` without overwriting an existing file and start a disposable database. Never point tests at the maintainer's shared development database. For a strictly isolated project and port:

```sh
test -e .env || cp .env.example .env
POSTGRES_PORT=55434 docker compose -p cronferry-test up -d --wait postgres
export DATABASE_URL='postgresql://cronferry:cronferry@127.0.0.1:55434/cronferry'
export SQLX_OFFLINE=true
make migrate
```

`make test` and every extended test target need PostgreSQL because library and process tests use `#[sqlx::test]` to create fresh databases. `make verify`, `make docs`, `make fmt`, `make lint`, and `cargo test --locked --example http_test_server` do not need a database. Use a disposable PostgreSQL instance and stop it after runs.

## Command selection

| Command | Database | Scope | Expected duration | Exclusions and notes |
| --- | --- | --- | --- | --- |
| `make verify` | No | Formatting, all-target Clippy, Rustdoc with warnings denied, and `http_test_server` example tests | ~2s warm | No PostgreSQL or integration tests |
| `make docs` | No | Rustdoc with `RUSTDOCFLAGS="-D warnings"` | ~1s warm | No link checker; relative links are reviewed manually |
| `make test` | Yes | All normal unit, API, security, OpenAPI, process, and example tests, serial | ~4 minutes warm | 111 passed, 5 ignored: two leadership fault scenarios, one contention fault, the soak, and the dispatch benchmark |
| `make test-distributed` | Yes | All 32 tests listed from `scheduler_processes.rs`, running the 27 runnable process, API-boundary, and history tests serial | ~2–3 minutes warm | Ignored fault, benchmark, and soak scenarios are skipped; reports selected runnable vs executed counts |
| `make test-faults` | Yes | Three selected ignored failure scenarios (database access loss, paused owner takeover/edit, uncertain renewal under contention) | ~60–90s | Not the full ignored suite; see Makefile filters |
| `make test-soak` | Yes | One ignored wall-clock scheduled-delivery soak | 1h default (`SOAK_SECONDS=3600`) | Explicit only; never routine CI. Override `SOAK_SECONDS=3` for a short smoke run |
| `make bench` | No | Optimized Criterion CPU microbenchmarks for scheduler primitives | ~20s warm | Explicit only; no database, not run by `make test`; see [benchmarks](benchmarks.md) |
| `make bench-integration` | Yes | One release-mode synthetic HTTP workload against its own disposable PostgreSQL container | ~20s plus release build | Defaults to 20 jobs and one replica; use `JOBS`, `REPLICAS`, `SPREAD_MS`, `IDLE`, `REPEATS`; see [measurements](measurements.md) |
| `make bench-matrix` | Yes | Repeatable burst, spread, and idle matrix in its own disposable container | several minutes plus release build | Starts and removes its container; raw output stays under `target/measurements/` |
| `make release-check` | Yes | `verify`, normal `test`, and `sqlx-prepare-check` | ~4–5 minutes warm | Requires SQLx CLI 0.9.1 and a migrated disposable database |
| `make sqlx-prepare-check` | Yes | Offline SQLx metadata verification | ~1s plus build | Refresh with `make sqlx-prepare` after schema or typed query changes |
| `cargo test --locked --test scheduler_processes -- --list` | No | Test discovery and filter checks | <1s warm | Lists 32 tests; add `--ignored --list` for 5 ignored tests |
| `cargo test --locked --example http_test_server -- --test-threads=1` | No | Example server unit tests | ~1.5s warm | Does not start the standalone example process |

CI runs the same Clippy command as `make lint`, `make docs`, `cargo test --locked --all-targets -- --test-threads=1`, and SQLx metadata checks. Local `make test` is also serial so timing and cleanup behavior match CI. Test-selection targets discover ignored status with `--ignored`, require every declared filter to match exactly one ignored test, reject empty or partial selections, and verify the executed count matches the selected count.

Run fault and soak tests locally against a disposable PostgreSQL instance. For a short soak smoke run:

```sh
SOAK_SECONDS=3 make test-soak
```

## Process suite groups and mappings

The integration target remains `tests/scheduler_processes.rs`; groups live under `tests/scheduler_processes/`:

| Group file | Contains |
| --- | --- |
| `common.rs` | Process launchers, log parsing, bounded wait helpers, database URL helpers, observation sink, and cleanup |
| `membership.rs` | Single-replica schedule/delivery, simultaneous starters and slow fourth node, cross-replica API/CRUD/role/manual-trigger behavior, and the ignored dispatch benchmark workload |
| `leadership.rs` | Master kill and full-restart takeover gaps, cold-start snapshot load past a boundary, paused stale master fencing, and ignored DB-loss/config-edit fault scenarios |
| `recovery.rs` | Persistent retry across restart, overloaded executor backlog, ambiguous delivery/manual recovery on a worker, and the ignored soak |
| `contention.rs` | Blocked coordination with delivery/API still available, and ignored uncertain-renewal fault recovery |
| `scale_in.rs` | Slow delivery during graceful scale-in without stolen live claims, and killed worker recovery as unknown without replay |
| `rollback.rs` | Rejected scheduled execution insert rollback and recovery |
| `history.rs` | Unit tests for scheduled uniqueness, attempt rows, and HTTP observation consistency checks |

Every wait loop has a deadline and contextual assertion. Process wrappers kill and wait for children and join log readers in `Drop`; the observation sink aborts its task in `Drop`. Automated HTTP targets bind `127.0.0.1:0` and use assigned ports. Test fixtures create one job per endpoint; no multi-target helpers exist.

## Fault scenarios and expected outcomes

| Scenario | Representative test | Expected outcome |
| --- | --- | --- |
| Master killed mid-run | `leadership::master_kill_skips_gap_and_materializes_first_future_once` | Promoted successor does not backfill the lease gap; an occurrence 3 seconds before promotion has no row; the first future occurrence materializes and delivers exactly once |
| All replicas killed and restarted | `leadership::full_restart_skips_gap_and_preserves_committed_work` | Existing executions survive; no gap rows; first future occurrence materializes once |
| Cold start slower than boundary | `leadership::slow_snapshot_load_past_boundary_uses_promotion_cutoff` | Coordination keeps heartbeating; snapshot uses promotion cutoff; the crossed boundary is materialized once at its logical time, not before promotion |
| Paused stale master resumes after takeover | `leadership::paused_stale_master_resume_does_not_write_after_promotion` | Resumed old master stops scheduling and cannot write an obsolete row even for a distinct job; receiver observes exactly one delivery |
| Database access loss and reconnect | `leadership::faults::database_access_loss_recovers_and_preserves_scheduling` (ignored) | Replica logs failures, reconnects, confirms the same grant, resumes scheduling, and creates no duplicate scheduled occurrences |
| Paused owner takeover with config edit | `leadership::faults::paused_owner_takeover_and_config_edit_do_not_duplicate` (ignored) | Successor materializes the edited request snapshot; stale owner resume writes nothing obsolete and creates no duplicate |
| Blocked coordination during delivery | `contention::blocked_coordination_keeps_delivery_and_api_available` | Coordination warning occurs while manual trigger via API and HTTP delivery still succeed; release resumes the same grant |
| Uncertain renewal under contention | `contention::faults::blocked_coordination_uncertain_renewal_preserves_progress_without_duplicates` (ignored) | Local scheduling pauses, then resumes the same epoch/cutoff without duplicate scheduled rows or receiver calls |
| Retry across restart | `recovery::pending_and_retry_work_survive_restart` | Same execution ID and idempotency key retry after process restart; final row and attempt history succeed |
| Ambiguous delivery and manual recovery | `recovery::ambiguous_delivery_is_not_replayed_and_manual_recovery_runs_on_worker` | Timeout becomes `unknown` with one receiver request and no automatic replay; manual trigger on a worker queues a new execution that succeeds |
| Rejected scheduled insert | `rollback::rejected_execution_insert_rolls_back_and_recovers` | Failed transaction leaves zero execution rows; after the constraint is removed, backoff retries and commits one scheduled occurrence |
| Scale-in during slow delivery | `scale_in::slow_delivery_survives_scale_in_without_stolen_claim` | Live claim token remains unchanged during SIGTERM of a replica; slow request completes once and graceful exit succeeds |
| Killed worker after target acceptance | `scale_in::killed_worker_after_acceptance_recovers_unknown_without_replay` | Expired lease becomes `unknown` with `lease_expired`; no automatic replay; fresh manual trigger on the surviving worker succeeds |

Durable rows and receiver observations are asserted independently in every process scenario. History helpers verify scheduled uniqueness separately from HTTP attempt counts; retries share one execution row, bounded waits record observed statuses, and receiver keys map to execution IDs without inferring delivery from database status alone.

## Local demo and cleanup

Follow the [local HTTP test server walkthrough](../examples/http_test_server/README.md) to run the example server, two replicas, real deliveries, persistent retries, holds, graceful drain, timeout/unknown outcomes, and cleanup against a disposable database.

- Child processes left after a failed hard-killed runner: inspect `pgrep -af '/target/debug/(cronferry|examples)'` and stop them manually.
- Port conflicts: test targets bind `127.0.0.1:0`; only the standalone demo uses fixed ports `8080`, `8081`, `9090`, and its PostgreSQL port.
- Test logs and evidence live outside the repository (typically `/tmp/opencode`). Never copy secrets, credentials, or raw request bodies into evidence.
- Stop the standalone demo processes and `docker compose -p cronferry-test down`; keep unrelated volumes. Test databases created by `sqlx::test` are isolated per test.
