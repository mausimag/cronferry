use super::*;
use crate::db::membership::{NodeRegistration, coordinate};
use chrono::Duration as ChronoDuration;
use serde_json::json;
use sqlx::PgPool;

fn now_micros() -> DateTime<Utc> {
    let now = Utc::now();
    DateTime::from_timestamp_micros(now.timestamp_micros()).unwrap()
}

async fn valid_grant(pool: &PgPool, node_id: Uuid) -> Leadership {
    let row = sqlx::query(
        "UPDATE scheduler_leader
         SET node_id = $1,
             epoch = epoch + 1,
             promoted_at = clock_timestamp(),
             lease_until = clock_timestamp() + interval '30 seconds'
         WHERE id = 1
         RETURNING epoch, promoted_at, lease_until",
    )
    .bind(node_id)
    .fetch_one(pool)
    .await
    .unwrap();

    Leadership {
        node_id,
        epoch: row.get("epoch"),
        promoted_at: row.get("promoted_at"),
        lease_until: row.get("lease_until"),
    }
}

async fn insert_job(pool: &PgPool, id: Uuid, name: &str, schedule: &str, url: &str, version: i64) {
    sqlx::query(
        "INSERT INTO jobs (id, name, schedule, timezone, url, version)
         VALUES ($1, $2, $3, 'UTC', $4, $5)",
    )
    .bind(id)
    .bind(name)
    .bind(schedule)
    .bind(url)
    .bind(version)
    .execute(pool)
    .await
    .unwrap();
}

fn job_at(
    id: Uuid,
    version: i64,
    schedule: &str,
    due_at: DateTime<Utc>,
    url: &str,
) -> ScheduledJob {
    ScheduledJob {
        schedule: cron::parse(schedule, id).unwrap(),
        timezone: jiff::tz::TimeZone::UTC,
        request_config: json!({
            "url": url,
            "method": "POST",
            "headers": {},
            "query_params": {},
            "body": null,
            "timeout_seconds": 30,
            "max_attempts": 1,
            "retry_backoff_seconds": 30,
        }),
        due: DueJob {
            wake_at: due_at,
            at: due_at,
            id,
            version,
        },
    }
}

async fn execution_count(pool: &PgPool, job_id: Uuid) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
        .bind(job_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn row(
    id: Uuid,
    version: i64,
    schedule: &str,
    timezone: &str,
    updated_at: DateTime<Utc>,
) -> SnapshotRow {
    SnapshotRow {
        id,
        version,
        schedule: schedule.into(),
        timezone: timezone.into(),
        updated_at,
        request_config: json!({"url": "https://example.com"}),
    }
}

#[test]
fn snapshot_starts_strictly_after_the_later_cutoff() {
    let promoted_at = DateTime::parse_from_rfc3339("2026-01-01T10:00:30Z")
        .unwrap()
        .to_utc();
    let existing = Uuid::from_u128(1);
    let edited = Uuid::from_u128(2);
    let boundary = Uuid::from_u128(3);
    let rows = vec![
        row(
            existing,
            1,
            "* * * * *",
            "UTC",
            DateTime::parse_from_rfc3339("2026-01-01T09:00:00Z")
                .unwrap()
                .to_utc(),
        ),
        row(
            edited,
            2,
            "* * * * *",
            "UTC",
            DateTime::parse_from_rfc3339("2026-01-01T10:02:10Z")
                .unwrap()
                .to_utc(),
        ),
        row(boundary, 1, "* * * * *", "UTC", promoted_at),
    ];

    let snapshot = build_snapshot(4, promoted_at, rows, None);
    assert_eq!(snapshot.version, 4);
    assert_eq!(
        snapshot.jobs[&existing].due.at.to_rfc3339(),
        "2026-01-01T10:01:00+00:00"
    );
    assert_eq!(
        snapshot.jobs[&edited].due.at.to_rfc3339(),
        "2026-01-01T10:03:00+00:00"
    );
    assert_eq!(
        snapshot.jobs[&boundary].due.at.to_rfc3339(),
        "2026-01-01T10:01:00+00:00"
    );
    assert_eq!(
        snapshot.jobs[&existing].due.at,
        snapshot.jobs[&existing].due.wake_at
    );
}

#[test]
fn reload_preserves_progress_for_same_version_and_rebuilds_changed_versions() {
    let promoted_at = DateTime::parse_from_rfc3339("2026-01-01T10:00:30Z")
        .unwrap()
        .to_utc();
    let id = Uuid::from_u128(10);
    let mut previous = build_snapshot(
        1,
        promoted_at,
        vec![row(id, 1, "* * * * *", "UTC", promoted_at)],
        None,
    );
    let progress = DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
        .unwrap()
        .to_utc();
    let backoff = progress + ChronoDuration::seconds(5);
    previous.jobs.get_mut(&id).unwrap().due.at = progress;
    previous.jobs.get_mut(&id).unwrap().due.wake_at = backoff;
    previous.heap.clear();
    previous.heap.push(Reverse(previous.jobs[&id].due.clone()));

    let reloaded = build_snapshot(
        2,
        promoted_at,
        vec![row(
            id,
            1,
            "* * * * *",
            "UTC",
            DateTime::parse_from_rfc3339("2026-01-01T10:05:00Z")
                .unwrap()
                .to_utc(),
        )],
        Some(&previous),
    );
    assert_eq!(reloaded.jobs[&id].due.at, progress);
    assert_eq!(reloaded.jobs[&id].due.wake_at, backoff);

    let edited_at = DateTime::parse_from_rfc3339("2026-01-01T10:10:30Z")
        .unwrap()
        .to_utc();
    let rebuilt = build_snapshot(
        3,
        promoted_at,
        vec![row(id, 2, "* * * * *", "UTC", edited_at)],
        Some(&previous),
    );
    assert_eq!(
        rebuilt.jobs[&id].due.at.to_rfc3339(),
        "2026-01-01T10:11:00+00:00"
    );
    assert_eq!(rebuilt.jobs[&id].due.wake_at, rebuilt.jobs[&id].due.at);
}

#[test]
fn snapshot_isolates_invalid_schedules_and_timezones() {
    let promoted_at = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .to_utc();
    let healthy = Uuid::from_u128(1);
    let rows = vec![
        row(healthy, 1, "* * * * *", "UTC", promoted_at),
        row(Uuid::from_u128(2), 1, "0 0 31 2 *", "UTC", promoted_at),
        row(Uuid::from_u128(3), 1, "not a schedule", "UTC", promoted_at),
        row(
            Uuid::from_u128(4),
            1,
            "* * * * *",
            "Mars/Olympus",
            promoted_at,
        ),
    ];

    let snapshot = build_snapshot(1, promoted_at, rows, None);
    assert_eq!(snapshot.jobs.len(), 1);
    assert!(snapshot.jobs.contains_key(&healthy));
    assert_eq!(snapshot.heap.len(), 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn snapshot_load_excludes_disabled_deleted_and_invalid_rows(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let healthy = Uuid::now_v7();
    insert_job(
        &pool,
        healthy,
        "healthy",
        "* * * * *",
        "https://example.com/ok",
        1,
    )
    .await;
    let disabled = Uuid::now_v7();
    insert_job(
        &pool,
        disabled,
        "disabled",
        "* * * * *",
        "https://example.com/no",
        1,
    )
    .await;
    sqlx::query("UPDATE jobs SET enabled = false WHERE id = $1")
        .bind(disabled)
        .execute(&pool)
        .await
        .unwrap();
    let deleted = Uuid::now_v7();
    insert_job(
        &pool,
        deleted,
        "deleted",
        "* * * * *",
        "https://example.com/no",
        1,
    )
    .await;
    sqlx::query("UPDATE jobs SET deleted_at = clock_timestamp() WHERE id = $1")
        .bind(deleted)
        .execute(&pool)
        .await
        .unwrap();
    let invalid = Uuid::now_v7();
    insert_job(
        &pool,
        invalid,
        "invalid",
        "0 0 31 2 *",
        "https://example.com/no",
        1,
    )
    .await;
    let bad_zone = Uuid::now_v7();
    insert_job(
        &pool,
        bad_zone,
        "bad-zone",
        "* * * * *",
        "https://example.com/no",
        1,
    )
    .await;
    sqlx::query("UPDATE jobs SET timezone = 'Mars/Olympus' WHERE id = $1")
        .bind(bad_zone)
        .execute(&pool)
        .await
        .unwrap();

    let snapshot = load_snapshot(&pool, grant, None).await.unwrap();
    assert_eq!(snapshot.jobs.len(), 1);
    assert!(snapshot.jobs.contains_key(&healthy));
    assert_eq!(
        snapshot.jobs[&healthy].request_config["url"],
        "https://example.com/ok"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_inserts_once_and_deduplicates_scheduled_occurrences(pool: PgPool) {
    let node_id = Uuid::now_v7();
    let grant = valid_grant(&pool, node_id).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "once",
        "* * * * *",
        "https://example.com/once",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/once");

    let first = materialize(&pool, grant, &job).await.unwrap();
    assert!(matches!(first, MaterializeOutcome::Inserted { .. }));
    assert_eq!(execution_count(&pool, job_id).await, 1);

    let second = materialize(&pool, grant, &job).await.unwrap();
    assert!(matches!(second, MaterializeOutcome::Duplicate { .. }));
    assert_eq!(execution_count(&pool, job_id).await, 1);

    let (trigger_kind, execution_id, config): (String, Uuid, Value) = sqlx::query_as(
        "SELECT trigger_kind, id, request_config FROM job_executions WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(trigger_kind, "scheduled");
    assert_eq!(execution_id.get_version_num(), 7);
    assert_eq!(config["url"], "https://example.com/once");
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_skips_missed_occurrence_without_inserting(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "missed",
        "* * * * *",
        "https://example.com/missed",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::seconds(11);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/missed");

    let outcome = materialize(&pool, grant, &job).await.unwrap();
    match outcome {
        MaterializeOutcome::Skipped { next } => assert!(next > Utc::now()),
        _ => panic!("expected missed occurrence skip"),
    }
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_late_within_grace_once_and_anchors_next_at_now(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "late-grace",
        "* * * * * *",
        "https://example.com/late",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::seconds(9);
    let job = job_at(job_id, 1, "* * * * * *", due_at, "https://example.com/late");

    let before = Utc::now();
    let outcome = materialize(&pool, grant, &job).await.unwrap();
    match outcome {
        MaterializeOutcome::Inserted { next } => assert!(next > before),
        _ => panic!("expected one late-but-grace occurrence"),
    }
    assert_eq!(execution_count(&pool, job_id).await, 1);
    let stored: DateTime<Utc> =
        sqlx::query_scalar("SELECT scheduled_at FROM job_executions WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored, due_at);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_defers_before_the_scheduled_time(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "future",
        "* * * * *",
        "https://example.com/future",
        1,
    )
    .await;
    let due_at = now_micros() + ChronoDuration::seconds(30);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/future");

    let outcome = materialize(&pool, grant, &job).await.unwrap();
    assert!(matches!(outcome, MaterializeOutcome::NotYet));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_rejects_wrong_node_epoch_and_expired_grant(pool: PgPool) {
    let node_id = Uuid::now_v7();
    let grant = valid_grant(&pool, node_id).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "fenced",
        "* * * * *",
        "https://example.com/fenced",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/fenced");

    let wrong_epoch = Leadership {
        epoch: grant.epoch + 1,
        ..grant
    };
    assert!(matches!(
        materialize(&pool, wrong_epoch, &job).await,
        Err(MaterializeError::GrantLost)
    ));

    let wrong_node = Leadership {
        node_id: Uuid::now_v7(),
        ..grant
    };
    assert!(matches!(
        materialize(&pool, wrong_node, &job).await,
        Err(MaterializeError::GrantLost)
    ));

    sqlx::query(
        "UPDATE scheduler_leader
         SET lease_until = clock_timestamp() - interval '1 second'
         WHERE id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        materialize(&pool, grant, &job).await,
        Err(MaterializeError::GrantLost)
    ));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_revalidates_job_version_and_uses_reloaded_snapshot_config(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "edited",
        "* * * * *",
        "https://example.com/old",
        1,
    )
    .await;
    let mut snapshot = load_snapshot(&pool, grant, None).await.unwrap();
    let old_job = snapshot.jobs[&job_id].clone();
    assert_eq!(old_job.request_config["url"], "https://example.com/old");

    sqlx::query(
        "UPDATE jobs
         SET url = 'https://example.com/new', version = version + 1,
             updated_at = clock_timestamp()
         WHERE id = $1",
    )
    .bind(job_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE scheduler_state SET version = version + 1 WHERE id = 1")
        .execute(&pool)
        .await
        .unwrap();

    let stale = materialize(&pool, grant, &old_job).await.unwrap();
    assert!(matches!(stale, MaterializeOutcome::Stale));
    assert_eq!(execution_count(&pool, job_id).await, 0);

    snapshot = load_snapshot(&pool, grant, Some(&snapshot)).await.unwrap();
    let mut new_job = snapshot.jobs[&job_id].clone();
    assert_eq!(new_job.due.version, 2);
    assert_eq!(new_job.request_config["url"], "https://example.com/new");
    new_job.due.at = now_micros() - ChronoDuration::milliseconds(500);
    new_job.due.wake_at = new_job.due.at;

    let inserted = materialize(&pool, grant, &new_job).await.unwrap();
    assert!(matches!(inserted, MaterializeOutcome::Inserted { .. }));
    let config: Value =
        sqlx::query_scalar("SELECT request_config FROM job_executions WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(config["url"], "https://example.com/new");
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_rechecks_job_state_under_lock(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "state",
        "* * * * *",
        "https://example.com/state",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/state");

    sqlx::query("UPDATE jobs SET enabled = false WHERE id = $1")
        .bind(job_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        materialize(&pool, grant, &job).await.unwrap(),
        MaterializeOutcome::Stale
    ));

    sqlx::query("UPDATE jobs SET enabled = true, deleted_at = clock_timestamp() WHERE id = $1")
        .bind(job_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        materialize(&pool, grant, &job).await.unwrap(),
        MaterializeOutcome::Stale
    ));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_waits_bounded_for_job_lock_and_rolls_back(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "locked",
        "* * * * *",
        "https://example.com/locked",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/locked");

    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM jobs WHERE id = $1 FOR UPDATE")
        .bind(job_id)
        .execute(&mut *lock)
        .await
        .unwrap();
    let error = materialize(&pool, grant, &job)
        .await
        .err()
        .expect("lock must time out");
    assert!(lock_contention(&error), "{error}");
    assert_eq!(execution_count(&pool, job_id).await, 0);
    lock.rollback().await.unwrap();

    assert!(matches!(
        materialize(&pool, grant, &job).await.unwrap(),
        MaterializeOutcome::Inserted { .. }
    ));
    assert_eq!(execution_count(&pool, job_id).await, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn promotion_first_fences_old_master_after_wait(pool: PgPool) {
    let old_node = Uuid::now_v7();
    let old_grant = valid_grant(&pool, old_node).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "fenced-wait",
        "* * * * *",
        "https://example.com/fenced",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/fenced");

    let successor = Uuid::now_v7();
    let mut promotion = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE scheduler_leader
         SET node_id = $1,
             epoch = $2,
             promoted_at = clock_timestamp(),
             lease_until = clock_timestamp() + interval '30 seconds'
         WHERE id = 1",
    )
    .bind(successor)
    .bind(old_grant.epoch + 1)
    .execute(&mut *promotion)
    .await
    .unwrap();

    let mut materialization = tokio::spawn({
        let pool = pool.clone();
        async move { materialize(&pool, old_grant, &job).await }
    });
    let early = tokio::time::timeout(Duration::from_millis(100), &mut materialization).await;
    assert!(early.is_err(), "materialization must wait behind promotion");
    promotion.commit().await.unwrap();

    let result = tokio::time::timeout(Duration::from_secs(2), materialization)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(MaterializeError::GrantLost)));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn materialize_rolls_back_on_insert_failure(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "reject",
        "* * * * *",
        "https://example.com/reject",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/reject");
    sqlx::query(
        "ALTER TABLE job_executions ADD CONSTRAINT reject_test
         CHECK (request_config->>'url' <> 'https://example.com/reject')",
    )
    .execute(&pool)
    .await
    .unwrap();

    assert!(materialize(&pool, grant, &job).await.is_err());
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn competing_materializations_produce_one_row(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "race",
        "* * * * *",
        "https://example.com/race",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/race");

    let (first, second) = tokio::join!(
        materialize(&pool, grant, &job),
        materialize(&pool, grant, &job)
    );
    let results = [first, second];
    let inserted = results
        .iter()
        .filter(|result| matches!(result, Ok(MaterializeOutcome::Inserted { .. })))
        .count();
    let duplicates = results
        .iter()
        .filter(|result| matches!(result, Ok(MaterializeOutcome::Duplicate { .. })))
        .count();
    assert_eq!(inserted, 1, "one insert wins");
    assert_eq!(duplicates, 1, "the other observes the committed duplicate");
    assert_eq!(execution_count(&pool, job_id).await, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn db_grant_functions_and_scheduler_agree_on_epoch_fencing(pool: PgPool) {
    let old_node = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("old"),
        http_port: None,
        started_at: Utc::now(),
    };
    let old_grant = coordinate(&pool, old_node, None, 10_000, Duration::from_millis(500))
        .await
        .unwrap()
        .unwrap();
    sqlx::query(
        "UPDATE scheduler_leader
         SET lease_until = clock_timestamp() - interval '1 second'
         WHERE id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    let new_node = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("new"),
        http_port: None,
        started_at: Utc::now(),
    };
    let new_grant = coordinate(&pool, new_node, None, 10_000, Duration::from_millis(500))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new_grant.epoch, old_grant.epoch + 1);

    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "epoch",
        "* * * * *",
        "https://example.com/epoch",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(job_id, 1, "* * * * *", due_at, "https://example.com/epoch");
    assert!(matches!(
        materialize(&pool, old_grant, &job).await,
        Err(MaterializeError::GrantLost)
    ));
    assert!(matches!(
        materialize(&pool, new_grant, &job).await.unwrap(),
        MaterializeOutcome::Inserted { .. }
    ));
}

async fn wait_for_early_database_second(pool: &PgPool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let micros: i64 = sqlx::query_scalar(
            "SELECT (extract(microseconds FROM clock_timestamp())::bigint % 1000000)",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if micros < 100_000 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "could not reach the early part of a database second"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_shared_guard_block(pool: &PgPool, guard_pid: i32) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let blocked: i64 = sqlx::query_scalar(
            "SELECT count(*)
             FROM pg_stat_activity
             WHERE datname = current_database()
               AND $1 = ANY(pg_blocking_pids(pid))",
        )
        .bind(guard_pid)
        .fetch_one(pool)
        .await
        .unwrap();
        if blocked > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "renewal did not wait behind the shared leadership guard"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_database_time(pool: &PgPool, after: DateTime<Utc>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        let passed: bool = sqlx::query_scalar("SELECT clock_timestamp() > $1")
            .bind(after)
            .fetch_one(pool)
            .await
            .unwrap();
        if passed {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "database clock did not pass {after}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn expired_renewal_after_shared_guard_wait_advances_epoch_and_fences_old_grant(pool: PgPool) {
    let node = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("renew-guard"),
        http_port: None,
        started_at: Utc::now(),
    };
    let acquired = coordinate(&pool, node, None, 1_000, Duration::from_secs(2))
        .await
        .unwrap()
        .expect("initial grant");

    let mut guard = crate::db::begin_bounded(&pool, Duration::from_secs(2), Duration::from_secs(2))
        .await
        .unwrap();
    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR SHARE")
        .execute(&mut *guard)
        .await
        .unwrap();
    let guard_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *guard)
        .await
        .unwrap();

    let renewal_pool = pool.clone();
    let renewal = tokio::spawn(async move {
        coordinate(
            &renewal_pool,
            node,
            Some(acquired),
            1_000,
            Duration::from_secs(3),
        )
        .await
    });
    wait_for_shared_guard_block(&pool, guard_pid).await;
    wait_until_database_time(&pool, acquired.lease_until).await;
    guard.commit().await.unwrap();

    let observed = tokio::time::timeout(Duration::from_secs(3), renewal)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .expect("a fresh acquisition should promote");
    assert!(
        observed.epoch > acquired.epoch,
        "an expired grant must not renew its old epoch"
    );
    assert!(observed.promoted_at > acquired.promoted_at);
    assert!(observed.lease_until > observed.promoted_at);

    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "expired-renewal",
        "* * * * *",
        "https://example.com/expired-renewal",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(
        job_id,
        1,
        "* * * * *",
        due_at,
        "https://example.com/expired-renewal",
    );
    assert!(matches!(
        materialize(&pool, acquired, &job).await,
        Err(MaterializeError::GrantLost)
    ));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn idle_shared_guard_is_aborted_and_successor_promotes(pool: PgPool) {
    let old_node = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("idle-owner"),
        http_port: None,
        started_at: Utc::now(),
    };
    let row = sqlx::query(
        "UPDATE scheduler_leader
         SET node_id = $1,
             epoch = 4,
             promoted_at = clock_timestamp(),
             lease_until = clock_timestamp() + interval '1 second'
         WHERE id = 1
         RETURNING promoted_at, lease_until",
    )
    .bind(old_node.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let old_grant = Leadership {
        node_id: old_node.id,
        epoch: 4,
        promoted_at: row.get("promoted_at"),
        lease_until: row.get("lease_until"),
    };

    let mut guard = crate::db::begin_bounded(&pool, Duration::from_secs(2), Duration::from_secs(2))
        .await
        .unwrap();
    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR SHARE")
        .execute(&mut *guard)
        .await
        .unwrap();
    wait_until_database_time(&pool, old_grant.lease_until).await;

    let successor = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("idle-successor"),
        http_port: None,
        started_at: Utc::now(),
    };
    let started = tokio::time::Instant::now();
    let promoted = coordinate(&pool, successor, None, 10_000, Duration::from_secs(6))
        .await
        .expect("successor acquisition must finish within the bounded idle timeout")
        .expect("successor should promote");
    assert_eq!(promoted.node_id, successor.id);
    assert!(promoted.epoch > old_grant.epoch);
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "successor promotion took {:?}",
        started.elapsed()
    );
    assert!(
        guard.commit().await.is_err(),
        "the idle guard connection must have been aborted"
    );

    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "idle-guard-job",
        "* * * * *",
        "https://example.com/idle-guard",
        1,
    )
    .await;
    let due_at = now_micros() - ChronoDuration::milliseconds(500);
    let job = job_at(
        job_id,
        1,
        "* * * * *",
        due_at,
        "https://example.com/idle-guard",
    );
    assert!(matches!(
        materialize(&pool, old_grant, &job).await,
        Err(MaterializeError::GrantLost)
    ));
    assert_eq!(execution_count(&pool, job_id).await, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn idle_exclusive_election_lock_is_aborted_and_candidate_promotes(pool: PgPool) {
    sqlx::query(
        "UPDATE scheduler_leader
         SET node_id = NULL,
             lease_until = clock_timestamp() - interval '1 second'
         WHERE id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut guard = crate::db::begin_bounded(&pool, Duration::from_secs(2), Duration::from_secs(2))
        .await
        .unwrap();
    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR UPDATE")
        .execute(&mut *guard)
        .await
        .unwrap();

    let candidate = NodeRegistration {
        id: Uuid::now_v7(),
        hostname: Some("idle-candidate"),
        http_port: None,
        started_at: Utc::now(),
    };
    let started = tokio::time::Instant::now();
    let promoted = coordinate(&pool, candidate, None, 10_000, Duration::from_secs(6))
        .await
        .expect("election must finish within the bounded idle timeout")
        .expect("candidate should promote");
    assert_eq!(promoted.node_id, candidate.id);
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "election took {:?}",
        started.elapsed()
    );
    assert!(
        guard.commit().await.is_err(),
        "the idle exclusive election connection must have been aborted"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn per_second_success_skips_intermediate_seconds_without_catchup_burst(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "per-second-insert",
        "* * * * * *",
        "https://example.com/per-second",
        1,
    )
    .await;
    wait_for_early_database_second(&pool).await;
    let (due_at, before): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT date_trunc('second', clock_timestamp()) - interval '3 seconds',
                clock_timestamp()",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let job = job_at(
        job_id,
        1,
        "* * * * * *",
        due_at,
        "https://example.com/per-second",
    );

    let outcome = materialize(&pool, grant, &job).await.unwrap();
    let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        before.timestamp(),
        after.timestamp(),
        "test crossed a database second boundary"
    );
    let expected_next = DateTime::from_timestamp(before.timestamp() + 1, 0).unwrap();
    match outcome {
        MaterializeOutcome::Inserted { next } => assert_eq!(next, expected_next),
        _ => panic!("expected one inserted occurrence"),
    }
    assert_eq!((expected_next - due_at).num_seconds(), 4);

    let rows: Vec<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT scheduled_at FROM job_executions WHERE job_id = $1 ORDER BY scheduled_at",
    )
    .bind(job_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows, vec![due_at]);
    let skipped_between: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at > $2 AND scheduled_at < $3",
    )
    .bind(job_id)
    .bind(due_at)
    .bind(expected_next)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(skipped_between, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn per_second_duplicate_skips_intermediate_seconds_without_catchup_burst(pool: PgPool) {
    let grant = valid_grant(&pool, Uuid::now_v7()).await;
    let job_id = Uuid::now_v7();
    insert_job(
        &pool,
        job_id,
        "per-second-duplicate",
        "* * * * * *",
        "https://example.com/per-second-duplicate",
        1,
    )
    .await;
    wait_for_early_database_second(&pool).await;
    let (due_at, before): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT date_trunc('second', clock_timestamp()) - interval '3 seconds',
                clock_timestamp()",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let job = job_at(
        job_id,
        1,
        "* * * * * *",
        due_at,
        "https://example.com/per-second-duplicate",
    );
    let existing_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, next_attempt_at,
             request_config, trigger_kind
         ) VALUES ($1, $2, 1, $3, 'pending', $3, $4, 'scheduled')",
    )
    .bind(existing_id)
    .bind(job_id)
    .bind(due_at)
    .bind(&job.request_config)
    .execute(&pool)
    .await
    .unwrap();

    let outcome = materialize(&pool, grant, &job).await.unwrap();
    let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        before.timestamp(),
        after.timestamp(),
        "test crossed a database second boundary"
    );
    let expected_next = DateTime::from_timestamp(before.timestamp() + 1, 0).unwrap();
    match outcome {
        MaterializeOutcome::Duplicate { next } => assert_eq!(next, expected_next),
        _ => panic!("expected a confirmed duplicate"),
    }
    assert_eq!((expected_next - due_at).num_seconds(), 4);

    let rows: Vec<(Uuid, DateTime<Utc>)> = sqlx::query_as(
        "SELECT id, scheduled_at FROM job_executions WHERE job_id = $1 ORDER BY scheduled_at",
    )
    .bind(job_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows, vec![(existing_id, due_at)]);
    let skipped_between: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at > $2 AND scheduled_at < $3",
    )
    .bind(job_id)
    .bind(due_at)
    .bind(expected_next)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(skipped_between, 0);
}
