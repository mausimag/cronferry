# Integration benchmarks

Run from the repository root on Linux with Rust, local Docker, and Python 3.9+. No running CronFerry, test server, or database is needed. The runner compiles in release mode, starts a temporary PostgreSQL container on a random loopback port, and removes it on exit. Each scenario gets a fresh database, real replica processes, and a local Axum receiver.

## Run one scenario

```sh
make bench-integration
make bench-integration JOBS=1000 REPLICAS=3 REPEATS=2
make bench-integration JOBS=1000 REPLICAS=3 SPREAD_MS=10000
make bench-integration IDLE=1 JOBS=50000 REPLICAS=1
```

Defaults are 20 jobs, one replica, a simultaneous synthetic burst, and one run. `SPREAD_MS` distributes synthetic target seconds across that interval; `IDLE=1` schedules every job a day in the future and expects zero executions. `REPEATS` repeats a single scenario; in `make bench-matrix` it repeats every matrix scenario.

The workload starts replicas first, waits until a valid master grant exists and all requested replicas are live, then inserts deterministic jobs with exact six-field UTC schedules after promotion. It waits until the master logs a snapshot containing all configured jobs before the target time, which proves configuration visibility and master acquisition before measurement. The receiver records every request key and path independently from PostgreSQL rows. Each job is configured to make one empty POST with one allowed attempt.

## Compare configurations

```sh
make bench-matrix
make bench-matrix REPEATS=2
```

The default matrix runs:

- 20 and 1,000 simultaneous jobs with one and three replicas.
- 1,000 jobs spread across 10 seconds with three replicas.
- 50,000 idle jobs on one replica.

All target schedules are synthetic exact-time cron expressions chosen for deterministic arrivals. They are not a model of real recurring cron traffic or minute-boundary fan-out. A positive `SPREAD_MS` separates staggered arrivals from simultaneous bursts; the idle case measures snapshot visibility without executions.

## Read the results

Each invocation prints a new directory under `target/measurements/`. Open `summary.md` first. The runner also saves `results.json`, environment metadata, and per-scenario logs. Keep these local. Copy evidence elsewhere before running cargo clean.

- **Scheduled / Requests** count execution rows created by the master and receiver observations. **Skipped / Missing** counts expected jobs without their scheduled row, including occurrences skipped by the ten-second lateness policy; **Duplicates** and **Unexpected** expose duplicate/unexpected rows or receiver errors. All must be zero for OK.
- **Scheduling p95** measures milliseconds from logical `scheduled_at` to execution `created_at`; **Completion p95** measures from logical `scheduled_at` to `finished_at`. **Rows/s** divides scheduled rows by the elapsed span from the earliest scheduled time to the last completion, not a CPU throughput claim.
- **RSS MiB** is the sum of replica process resident memory at report time.
- **CHECK** means timeout, incomplete delivery, inconsistent rows, or receiver mismatch. The matrix finishes remaining measurements and exits unsuccessfully. A test or setup error stops the run immediately. Inspect the scenario log and JSON before interpreting results.

Use the same host, release revision, configuration, and warm-up procedure for comparisons. Keep all repetitions, including misses. These local experiments do not establish production capacity or claim 50,000 executions per second.

## Recorded results

Measured on 2026-12-20 with a release build on the local Linux host using the runner above. Each row is one fresh disposable PostgreSQL container and fresh databases; the 20-job/3-replica burst was repeated twice. All runs reported zero skips, duplicates, unexpected rows, and receiver mismatches. These are single-host observations, not production capacity claims.

| Scenario | Jobs | Replicas | Spread ms | Scheduled / expected | Requests | Scheduling p95 ms | Completion p95 ms | Rows/s | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| burst | 20 | 1 | 0 | 20 / 20 | 20 | 76.0 | 229.0 | 84.0 | 15.5 |
| burst | 20 | 3 | 0 | 20 / 20 | 20 | 78.0 | 143.0 | 137.0 | 43.2 |
| burst | 20 | 3 | 0 | 20 / 20 | 20 | 78.0 | 138.0 | 139.9 | 43.4 |
| burst | 1,000 | 1 | 0 | 1,000 / 1,000 | 1,000 | 3,075.0 | 8,525.0 | 111.9 | 19.4 |
| burst | 1,000 | 3 | 0 | 1,000 / 1,000 | 1,000 | 2,181.0 | 2,600.0 | 365.6 | 48.8 |
| spread | 1,000 | 3 | 10,000 | 1,000 / 1,000 | 1,000 | 323.0 | 348.0 | 99.5 | 48.8 |
| idle | 50,000 | 1 | 0 | 0 / 0 | 0 | — | — | — | 110.2 |

The 1,000-job simultaneous burst with one replica remained within the ten-second lateness tolerance but had much higher scheduling and completion latency than the three-replica run. Spreading 1,000 jobs over ten seconds produced low latency per job but fewer scheduled rows per second than the simultaneous three-replica burst because the workload itself was spread over time. The 50,000-job idle case measured snapshot visibility and memory only; it did not execute HTTP requests. Raw runner directories are created under `target/measurements/` (ignored by Git), and command logs used for these numbers were kept outside the repository in `/tmp/opencode/`.
