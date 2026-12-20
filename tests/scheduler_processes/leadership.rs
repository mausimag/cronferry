use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use sqlx::{PgPool, types::Uuid};

use crate::common::{
    ObservationSink, cron_at, current_database, database_url_for, insert_job,
    next_whole_second_after, send_sigcont, send_sigstop, spawn_replica, valid_leader,
    wait_for_leader, wait_for_leader_epoch, wait_for_log, wait_for_registered_node, whole_second,
};

async fn wait_for_scheduled_execution(
    pool: &PgPool,
    job_id: Uuid,
    scheduled_at: chrono::DateTime<Utc>,
    timeout: Duration,
) -> Uuid {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        let rows: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM job_executions
             WHERE job_id = $1 AND scheduled_at = $2 AND trigger_kind = 'scheduled'
             ORDER BY id",
        )
        .bind(job_id)
        .bind(scheduled_at)
        .fetch_all(pool)
        .await
        .unwrap();
        if rows.len() == 1 {
            return rows[0];
        }
        assert!(rows.len() < 2, "duplicate scheduled occurrence: {rows:?}");
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduled occurrence {scheduled_at} did not materialize once"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_single_master_process(
    pool: &PgPool,
    first: &crate::common::LoggedProcess,
    second: &crate::common::LoggedProcess,
    timeout: Duration,
) -> (Uuid, Uuid, Uuid) {
    let first_node = wait_for_registered_node(first, timeout).await;
    let second_node = wait_for_registered_node(second, timeout).await;
    let leader = wait_for_leader(pool, timeout).await;
    assert_ne!(first_node, second_node);
    (leader.node_id, first_node, second_node)
}

#[sqlx::test(migrations = "./migrations")]
async fn master_kill_skips_gap_and_materializes_first_future_once(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let job_id = insert_job(
        &pool,
        "failover-job",
        "* * * * * *",
        &format!("{}/failover", sink.base_url),
    )
    .await;

    let mut first = spawn_replica(&database_url, "failover-a", &[]);
    let mut second = spawn_replica(&database_url, "failover-b", &[]);
    let (leader_node, first_node, second_node) =
        wait_for_single_master_process(&pool, &first, &second, Duration::from_secs(6)).await;
    let old_leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    assert_eq!(old_leader.node_id, leader_node);

    sink.wait_for_at_least(1, Duration::from_secs(10)).await;
    if leader_node == first_node {
        first.stop();
    } else {
        assert_eq!(leader_node, second_node);
        second.stop();
    }

    let last_old_scheduled: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT max(scheduled_at) FROM job_executions WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    let new_leader = wait_for_leader_epoch(&pool, old_leader.epoch, Duration::from_secs(25)).await;
    assert_ne!(new_leader.node_id, old_leader.node_id);
    let three_seconds_before = whole_second(new_leader.promoted_at) - ChronoDuration::seconds(3);
    assert!(three_seconds_before > last_old_scheduled);

    let gap_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at > $2 AND scheduled_at <= $3",
    )
    .bind(job_id)
    .bind(last_old_scheduled)
    .bind(new_leader.promoted_at)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(gap_rows, 0, "promotion must not backfill the gap");
    let three_before_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at = $2",
    )
    .bind(job_id)
    .bind(three_seconds_before)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        three_before_rows, 0,
        "the occurrence three seconds before promotion must be lost"
    );

    let first_future = next_whole_second_after(new_leader.promoted_at);
    let execution_id =
        wait_for_scheduled_execution(&pool, job_id, first_future, Duration::from_secs(8)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sink
            .observations()
            .iter()
            .any(|observation| observation.key == execution_id)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "first future occurrence was not delivered"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let duplicate_first_future: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at = $2 AND trigger_kind = 'scheduled'",
    )
    .bind(job_id)
    .bind(first_future)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(duplicate_first_future, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn full_restart_skips_gap_and_preserves_committed_work(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let job_id = insert_job(
        &pool,
        "restart-gap-job",
        "* * * * * *",
        &format!("{}/restart", sink.base_url),
    )
    .await;

    let mut first = spawn_replica(&database_url, "restart-a", &[]);
    wait_for_registered_node(&first, Duration::from_secs(5)).await;
    let old_leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    sink.wait_for_at_least(1, Duration::from_secs(10)).await;
    let committed_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM job_executions WHERE job_id = $1 ORDER BY created_at LIMIT 1",
    )
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    first.stop();

    let last_old_scheduled: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT max(scheduled_at) FROM job_executions WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    let restarted = spawn_replica(&database_url, "restart-b", &[]);
    wait_for_registered_node(&restarted, Duration::from_secs(5)).await;
    let new_leader = wait_for_leader_epoch(&pool, old_leader.epoch, Duration::from_secs(25)).await;
    let three_seconds_before = whole_second(new_leader.promoted_at) - ChronoDuration::seconds(3);
    assert!(three_seconds_before > last_old_scheduled);

    let gap_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at > $2 AND scheduled_at <= $3",
    )
    .bind(job_id)
    .bind(last_old_scheduled)
    .bind(new_leader.promoted_at)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(gap_rows, 0);
    let three_before_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions WHERE job_id = $1 AND scheduled_at = $2",
    )
    .bind(job_id)
    .bind(three_seconds_before)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(three_before_rows, 0);

    let preserved: (String, i32) =
        sqlx::query_as("SELECT trigger_kind, attempt FROM job_executions WHERE id = $1")
            .bind(committed_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(preserved.0, "scheduled");
    assert!(preserved.1 >= 1);

    let first_future = next_whole_second_after(new_leader.promoted_at);
    wait_for_scheduled_execution(&pool, job_id, first_future, Duration::from_secs(8)).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn slow_snapshot_load_past_boundary_uses_promotion_cutoff(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let target = whole_second(Utc::now()) + ChronoDuration::seconds(6);
    let job_id = insert_job(
        &pool,
        "slow-load-job",
        &cron_at(target),
        &format!("{}/slow-load", sink.base_url),
    )
    .await;

    let mut jobs_lock = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *jobs_lock)
        .await
        .unwrap();

    let replica = spawn_replica(&database_url, "slow-load", &[]);
    wait_for_log(
        &replica,
        "Scheduler leadership acquired",
        Duration::from_secs(5),
    )
    .await;
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    assert!(target > leader.promoted_at);

    let wait_until = target + ChronoDuration::milliseconds(500);
    if let Ok(remaining) = (wait_until - Utc::now()).to_std() {
        tokio::time::sleep(remaining).await;
    }
    let renewed = valid_leader(&pool)
        .await
        .expect("leader remains valid during slow load");
    assert!(
        renewed.lease_until > leader.lease_until,
        "coordination heartbeat must continue while the snapshot load waits"
    );
    jobs_lock.commit().await.unwrap();

    let execution_id =
        wait_for_scheduled_execution(&pool, job_id, target, Duration::from_secs(6)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sink
            .observations()
            .iter()
            .any(|observation| observation.key == execution_id)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow-load occurrence did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let before_or_at_promotion: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = $1 AND scheduled_at <= $2",
    )
    .bind(job_id)
    .bind(leader.promoted_at)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(before_or_at_promotion, 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn paused_stale_master_resume_does_not_write_after_promotion(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let target = whole_second(Utc::now()) + ChronoDuration::seconds(20);
    let _activity = insert_job(
        &pool,
        "paused-activity",
        "* * * * * *",
        &format!("{}/activity", sink.base_url),
    )
    .await;
    let target_job = insert_job(
        &pool,
        "paused-target",
        &cron_at(target),
        &format!("{}/target", sink.base_url),
    )
    .await;

    let stale = spawn_replica(&database_url, "paused-a", &[]);
    wait_for_registered_node(&stale, Duration::from_secs(5)).await;
    let old_leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    assert!(old_leader.promoted_at < target);
    sink.wait_for_count(1, Duration::from_secs(8)).await;

    send_sigstop(&stale);
    let successor = spawn_replica(&database_url, "paused-b", &[]);
    let successor_node = wait_for_registered_node(&successor, Duration::from_secs(5)).await;
    let new_leader = wait_for_leader_epoch(&pool, old_leader.epoch, Duration::from_secs(25)).await;
    assert_eq!(new_leader.node_id, successor_node);
    assert!(new_leader.promoted_at < target);

    let execution_id =
        wait_for_scheduled_execution(&pool, target_job, target, Duration::from_secs(8)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    send_sigcont(&stale);
    wait_for_log(&stale, "Scheduler leadership lost", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let rows: Vec<(Uuid, chrono::DateTime<Utc>)> =
        sqlx::query_as("SELECT id, scheduled_at FROM job_executions WHERE job_id = $1")
            .bind(target_job)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, vec![(execution_id, target)]);
    let target_observations: Vec<_> = sink
        .observations()
        .into_iter()
        .filter(|observation| observation.path == "/target")
        .collect();
    assert_eq!(target_observations.len(), 1);
    assert_eq!(target_observations[0].key, execution_id);
}

mod faults {
    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore]
    async fn database_access_loss_recovers_and_preserves_scheduling(pool: PgPool) {
        let database = current_database(&pool).await;
        let database_url = database_url_for(&std::env::var("DATABASE_URL").unwrap(), &database);
        let sink = ObservationSink::start().await;
        let job_id = insert_job(
            &pool,
            "reconnect-job",
            "* * * * * *",
            &format!("{}/reconnect", sink.base_url),
        )
        .await;

        let replica = spawn_replica(&database_url, "reconnect", &[]);
        wait_for_registered_node(&replica, Duration::from_secs(5)).await;
        let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
        sink.wait_for_at_least(1, Duration::from_secs(10)).await;

        let maintenance_url = database_url_for(&std::env::var("DATABASE_URL").unwrap(), "postgres");
        let admin = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&maintenance_url)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER DATABASE \"{}\" ALLOW_CONNECTIONS false",
            database.replace('"', "\"\"")
        )))
        .execute(&admin)
        .await
        .unwrap();
        sqlx::query(
            "SELECT pg_terminate_backend(pid)
             FROM pg_stat_activity
             WHERE datname = $1 AND pid <> pg_backend_pid()",
        )
        .bind(&database)
        .execute(&admin)
        .await
        .unwrap();

        wait_for_log(&replica, "Execution claim failed", Duration::from_secs(5)).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER DATABASE \"{}\" ALLOW_CONNECTIONS true",
            database.replace('"', "\"\"")
        )))
        .execute(&admin)
        .await
        .unwrap();
        admin.close().await;

        let verify = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&database_url)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let scheduled: i64 =
                sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_one(&verify)
                    .await
                    .unwrap_or(0);
            if scheduled >= 1 && sink.observations().len() >= 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "replica did not resume scheduling after database reconnect"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let current: (Option<Uuid>, i64, chrono::DateTime<Utc>) =
            sqlx::query_as("SELECT node_id, epoch, promoted_at FROM scheduler_leader WHERE id = 1")
                .fetch_one(&verify)
                .await
                .unwrap();
        assert_eq!(current.0, Some(leader.node_id));
        assert_eq!(current.1, leader.epoch);
        assert_eq!(current.2, leader.promoted_at);
        let duplicates: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT job_id, scheduled_at
                 FROM job_executions
                 WHERE trigger_kind = 'scheduled'
                 GROUP BY job_id, scheduled_at
                 HAVING count(*) > 1
             ) duplicates",
        )
        .fetch_one(&verify)
        .await
        .unwrap();
        assert_eq!(duplicates, 0);
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore]
    async fn paused_owner_takeover_and_config_edit_do_not_duplicate(pool: PgPool) {
        let database_url = database_url_for(
            &std::env::var("DATABASE_URL").unwrap(),
            &current_database(&pool).await,
        );
        let sink = ObservationSink::start().await;
        let job_id = insert_job(
            &pool,
            "edit-takeover-job",
            "* * * * * *",
            &format!("{}/old", sink.base_url),
        )
        .await;

        let stale = spawn_replica(&database_url, "edit-stale", &[]);
        wait_for_registered_node(&stale, Duration::from_secs(5)).await;
        let old_leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
        sink.wait_for_at_least(1, Duration::from_secs(10)).await;

        send_sigstop(&stale);
        let successor = spawn_replica(&database_url, "edit-successor", &[]);
        wait_for_registered_node(&successor, Duration::from_secs(5)).await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "UPDATE jobs
             SET url = $2, version = version + 1, updated_at = clock_timestamp()
             WHERE id = $1",
        )
        .bind(job_id)
        .bind(format!("{}/new", sink.base_url))
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("UPDATE scheduler_state SET version = version + 1 WHERE id = 1")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let new_leader =
            wait_for_leader_epoch(&pool, old_leader.epoch, Duration::from_secs(25)).await;
        assert_ne!(new_leader.node_id, old_leader.node_id);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM job_executions
                 WHERE job_id = $1 AND scheduled_at > $2
                   AND request_config->>'url' LIKE '%/new'",
            )
            .bind(job_id)
            .bind(new_leader.promoted_at)
            .fetch_one(&pool)
            .await
            .unwrap_or(0);
            if count >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "successor did not materialize the edited job"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        send_sigcont(&stale);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let stale_writes: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM job_executions
             WHERE job_id = $1 AND scheduled_at <= $2
               AND request_config->>'url' LIKE '%/new'",
        )
        .bind(job_id)
        .bind(new_leader.promoted_at)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stale_writes, 0);
        let duplicates: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT scheduled_at
                 FROM job_executions
                 WHERE job_id = $1 AND trigger_kind = 'scheduled'
                 GROUP BY scheduled_at
                 HAVING count(*) > 1
             ) duplicates",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(duplicates, 0);
        let missing_observation = sink
            .observations()
            .into_iter()
            .any(|observation| !matches!(observation.path.as_str(), "/old" | "/new"));
        assert!(!missing_observation);
    }
}
