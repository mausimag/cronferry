# Test contributor rules

These rules apply to `tests/` and the example test server. See [testing guide](../docs/testing.md) for setup and command selection.

## Disposable databases

- Always use a disposable PostgreSQL instance or an isolated database. Never point tests at a shared development or production database.
- `#[sqlx::test(migrations = "./migrations")]` creates a fresh database per test. The PostgreSQL role needs database creation and migration privileges.
- Override `DATABASE_URL` in the shell when the disposable database is not on the default port. Do not edit `.env` to point at a shared server.
- Stop disposable containers after runs. Do not delete volumes belonging to unrelated databases.

## Process and server teardown

- Shared process and server helpers live in `tests/scheduler_processes/common.rs`. `Process` and `LoggedProcess` kill and wait for child processes and join log readers in `Drop`; `ObservationSink` aborts its task in `Drop`. Keep cleanup in `Drop` so early returns and panics do not leak children or listeners.
- Bind automated HTTP targets to `127.0.0.1:0` and use the assigned port. Never use fixed test ports or new production dependencies.
- Reuse the example server only when its contract matches the test; process tests use local in-process sinks for deterministic barriers and failure injection.
- Create one job per HTTP endpoint in fixtures; do not add job-target helpers, target arrays, or multi-target fan-out builders.
- Wait for child exit (`wait_for_process_exit` or a bounded wait loop) before asserting durable state. Check for leaked processes and listeners after suite changes.

## Bounded waits and deterministic fault control

- Every wait loop needs a deadline and an assertion with context. Prefer `tokio::time::timeout` or a monotonic deadline; never loop unbounded.
- Keep assertions, readiness barriers, timing controls, and fault injection local to the scenario that owns them. Shared helpers may parse logs, launch processes, bind ephemeral sinks, and clean up.
- Use PostgreSQL locks, constraints, schemas/views, and signals to inject faults deterministically. Record observed statuses, attempts, timestamps, and counts in assertions or sanitized output.
- Use `make test` for the normal suite, `make test-distributed` for competing replica suites, `make test-faults` for selected ignored failures, and `make test-soak` for long-running delivery tests. Extended targets fail when their selection is empty.

## Evidence and ignore conventions

- Mark long, optional, or fault-injection scenarios `#[ignore]`; keep the normal `make test` suite under a few minutes and keep the default soak out of routine CI.
- Place each test in its behavior group under `tests/scheduler_processes/`: membership, leadership failover, recovery, contention, scale-in, or rollback. Exercise both lock orders for stale masters. Verify that every promotion skips missed schedules while preserving committed work. Add a representative ignored case when adding a new group scenario.
- Keep large logs and benchmark output outside the repository (`/tmp/opencode` is fine). Record commands, environment overrides, selected counts, durations, and sanitized results in the task evidence; never record credentials, raw bodies, or secret values.
- Document new environment knobs and expected outcomes in `docs/testing.md`. Keep narrow filter mappings current when moving tests.
