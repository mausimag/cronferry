use std::{hint::black_box, time::Duration};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use cronferry::scheduler::bench_support::{
    BenchSchedule, BenchSnapshot, SnapshotInput, parse_schedule, resolved_schedule,
};
use jiff::tz::TimeZone;
use uuid::Uuid;

fn fixed_id() -> Uuid {
    Uuid::parse_str("01890f00-0000-7000-8000-0000000000ab").expect("fixed UUID is valid")
}

fn fixed_base_time() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .expect("fixed benchmark timestamp is valid")
        .with_timezone(&Utc)
}

fn fixed_snapshot_inputs(count: u64) -> Vec<SnapshotInput> {
    let base = fixed_base_time();
    let schedules = [
        "* * * * *",
        "0 9 * * 1-5",
        "*/15 2,14 1-28 1,7 *",
        "30 2 * * *",
    ];
    let timezones = ["UTC", "America/New_York", "Europe/Lisbon"];

    (0..count)
        .map(|index| {
            let mut bytes = [0u8; 16];
            bytes[8..].copy_from_slice(&index.to_be_bytes());
            SnapshotInput {
                id: Uuid::from_bytes(bytes),
                version: 1,
                schedule: schedules[usize::from(index as u8) % schedules.len()].to_owned(),
                timezone: timezones[usize::from(index as u8) % timezones.len()].to_owned(),
                updated_at: base,
            }
        })
        .collect()
}

fn cron_parsing(c: &mut Criterion) {
    let id = fixed_id();
    for (name, expression) in [
        ("cron_parse/five_field_every_minute", "* * * * *"),
        ("cron_parse/five_field_weekday_morning", "0 9 * * 1-5"),
        ("cron_parse/six_field_step", "*/10 * * * * *"),
        ("cron_parse/five_field_multi_value", "*/15 2,14 1-28 1,7 *"),
    ] {
        assert!(parse_schedule(expression, id).is_ok(), "{name}");
        c.bench_function(name, |bencher| {
            bencher.iter(|| black_box(parse_schedule(black_box(expression), id)));
        });
    }
}

fn resolve_h(c: &mut Criterion) {
    let id = fixed_id();
    for (name, expression) in [
        ("resolve_h/five_field_minute_hour", "H H * * *"),
        ("resolve_h/six_field_seconds_minutes_hours", "H H H * * *"),
        ("resolve_h/six_field_ordinary", "0 0 9 * * *"),
    ] {
        assert!(resolved_schedule(expression, id).is_ok(), "{name}");
        c.bench_function(name, |bencher| {
            bencher.iter(|| black_box(resolved_schedule(black_box(expression), id)));
        });
    }
}

fn next_occurrence(c: &mut Criterion) {
    let id = fixed_id();
    for (name, expression, zone, after) in [
        (
            "next_occurrence/utc_every_five_minutes",
            "*/5 * * * *",
            "UTC",
            "2026-01-01T00:00:00Z",
        ),
        (
            "next_occurrence/six_field_every_ten_seconds",
            "*/10 * * * * *",
            "UTC",
            "2026-01-01T00:00:00Z",
        ),
        (
            "next_occurrence/spring_forward_gap",
            "30 2 * * *",
            "America/New_York",
            "2026-03-08T06:00:00Z",
        ),
        (
            "next_occurrence/fall_back_repeated",
            "30 1 * * *",
            "America/New_York",
            "2026-11-01T04:00:00Z",
        ),
    ] {
        let schedule = BenchSchedule::parse(expression, id).expect("benchmark cron is valid");
        let timezone = TimeZone::get(zone).expect("fixed benchmark timezone is valid");
        let after = DateTime::parse_from_rfc3339(after)
            .expect("fixed benchmark timestamp is valid")
            .with_timezone(&Utc);
        assert!(schedule.next_occurrence(&timezone, after).is_ok(), "{name}");

        c.bench_function(name, |bencher| {
            bencher.iter(|| {
                black_box(schedule.next_occurrence(black_box(&timezone), black_box(after)))
            });
        });
    }
}

fn heap_advancement(c: &mut Criterion) {
    let base = fixed_base_time();
    let inputs = fixed_snapshot_inputs(1_000);
    let mut snapshot = BenchSnapshot::build(inputs, 1, base);
    assert_eq!(snapshot.job_count(), 1_000);
    let mut next = base + ChronoDuration::seconds(1_000);

    c.bench_function("heap_advance/1000_jobs", |bencher| {
        bencher.iter(|| {
            next += ChronoDuration::seconds(1);
            snapshot.advance(black_box(next));
        });
    });
}

fn snapshot_construction(c: &mut Criterion) {
    let base = fixed_base_time();
    let inputs = fixed_snapshot_inputs(100);
    let check = BenchSnapshot::build(inputs.clone(), 1, base);
    assert_eq!(check.job_count(), 100);
    drop(check);

    c.bench_function("snapshot_build/100_jobs", |bencher| {
        bencher.iter_batched(
            || inputs.clone(),
            |inputs| black_box(BenchSnapshot::build(inputs, 1, base)),
            BatchSize::SmallInput,
        );
    });
}

fn heap_burst(c: &mut Criterion) {
    let base = fixed_base_time();
    let inputs = fixed_snapshot_inputs(1_000);
    let check = BenchSnapshot::build(inputs.clone(), 1, base);
    assert_eq!(check.job_count(), 1_000);
    drop(check);

    c.bench_function("heap_burst/1000_jobs_advance_all", |bencher| {
        bencher.iter_batched(
            || BenchSnapshot::build(inputs.clone(), 1, base),
            |mut snapshot| {
                let mut next = base + ChronoDuration::seconds(1_000);
                for _ in 0..1_000 {
                    next += ChronoDuration::seconds(1);
                    snapshot.advance(next);
                }
            },
            BatchSize::SmallInput,
        );
    });
}

criterion_group!(
    name = benches;
    config = Criterion::default()
        .sample_size(50)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(1));
    targets =
        cron_parsing,
        resolve_h,
        next_occurrence,
        heap_advancement,
        snapshot_construction,
        heap_burst
);
criterion_main!(benches);
