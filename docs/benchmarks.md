# CPU microbenchmarks

`make bench` runs optimized, single-process CPU microbenchmarks for the scheduler primitives. They need no PostgreSQL database, network, or environment variables. They are not part of routine CI and have no absolute speed thresholds.

## Command and setup

```sh
make bench
```

The Makefile runs `cargo bench --locked --features bench-support --bench scheduler -- --noplot`. The `bench-support` feature exposes only a hidden `bench_support` shim over private scheduler code; production builds do not include it. The benchmark target declares `required-features = ["bench-support"]`, so `cargo test --all-targets` with default features compiles and runs normal tests only, not a benchmark campaign.

Criterion 0.8.2 is a development-only dependency with `default-features = false` and only the `cargo_bench_support` feature enabled. Upstream metadata reports `rust-version = 1.86`, compatible with this project's `rust-version = 1.94.1`.

## Fixed inputs and measured work

| Benchmark | Fixed input | Setup outside measurement | Measured work |
| --- | --- | --- | --- |
| `cron_parse/*` | Five-field every-minute, weekday morning, multi-value expressions and a six-field step expression with a fixed UUID | Compiled parser and literal strings | Parsing one expression through the shared production parser |
| `resolve_h/*` | Five-field `H H * * *`, six-field `H H H * * *`, and ordinary six-field expression with a fixed UUID | Fixed UUID and literal strings | Parsing and deterministic XXH64 `H` resolution once |
| `next_occurrence/*` | UTC five-field/ten-second schedules and America/New_York spring-forward gap (`30 2 * * *` at `2026-03-08T06:00:00Z`) and fall-back repeated time (`30 1 * * *` at `2026-11-01T04:00:00Z`) | Parsed schedule and timezone and fixed `after` timestamp | One production next-occurrence calculation including DST handling |
| `heap_advance/1000_jobs` | 1,000 enabled jobs with deterministic UUIDs, schedules, timezones, and future occurrences | Snapshot parsed and built once before timing | Pop earliest due job and reinsert it with a later wake time |
| `snapshot_build/100_jobs` | 100 deterministic job rows cycling four schedules and three timezones | Input clone via `iter_batched` setup, excluded from timing | Parsing/resolving schedules and timezones and building the job map and heap |
| `heap_burst/1000_jobs_advance_all` | Same 1,000-job deterministic set | Snapshot built once per batch outside timing | Advancing all 1,000 jobs through the min-heap in one realistic burst |

Each benchmark uses 50 samples, a 1-second warm-up, and a 1-second measurement time. Criterion stores output under `target/criterion` (ignored by Git); raw console logs for recorded runs are kept outside the repository.

For actual CronFerry processes and PostgreSQL, see [integration benchmarks](measurements.md). The integration runner separates burst, spread, and idle workload types and reports unique occurrences, skips/missing rows, duplicates, scheduling latency, and completion latency.

## Recorded sample

One local release run of `make bench` on 2026-12-20 (median time, single host; not a performance guarantee):

| Benchmark | Median |
| --- | ---: |
| `cron_parse/five_field_every_minute` | 658.7 ns |
| `cron_parse/six_field_step` | 769.2 ns |
| `cron_parse/five_field_multi_value` | 1.27 µs |
| `resolve_h/five_field_minute_hour` | 778.2 ns |
| `resolve_h/six_field_seconds_minutes_hours` | 844.5 ns |
| `next_occurrence/utc_every_five_minutes` | 280.9 ns |
| `next_occurrence/six_field_every_ten_seconds` | 176.9 ns |
| `next_occurrence/spring_forward_gap` | 1.70 µs |
| `heap_advance/1000_jobs` | 90.4 ns |
| `snapshot_build/100_jobs` | 142.4 µs |
| `heap_burst/1000_jobs_advance_all` | 229.1 µs |

Raw Criterion and console output stayed outside Git or under ignored `target/` directories.
