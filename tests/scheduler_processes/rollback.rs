use std::time::Duration;

use sqlx::{PgPool, types::Uuid};

use crate::common::{
    ObservationSink, current_database, database_url_for, insert_job, spawn_replica,
    wait_for_leader, wait_for_registered_node,
};

#[sqlx::test(migrations = "./migrations")]
async fn rejected_execution_insert_rolls_back_and_recovers(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let url = format!("{}/rollback", sink.base_url);
    let job_id = insert_job(&pool, "rollback-job", "* * * * * *", &url).await;

    sqlx::query(
        "ALTER TABLE job_executions
         ADD CONSTRAINT reject_rollback_job
         CHECK (request_config->>'url' NOT LIKE '%/rollback')",
    )
    .execute(&pool)
    .await
    .unwrap();

    let replica = spawn_replica(&database_url, "rollback", &[]);
    wait_for_registered_node(&replica, Duration::from_secs(5)).await;
    wait_for_leader(&pool, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, 0, "failed insert must roll back completely");

    sqlx::query("ALTER TABLE job_executions DROP CONSTRAINT reject_rollback_job")
        .execute(&pool)
        .await
        .unwrap();
    let observations = sink.wait_for_count(1, Duration::from_secs(10)).await;
    assert_eq!(observations[0].path, "/rollback");
    let execution_id = observations[0].key;
    let rows: Vec<(Uuid, chrono::DateTime<chrono::Utc>, String, String)> = sqlx::query_as(
        "SELECT id, scheduled_at, status, trigger_kind
         FROM job_executions WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, execution_id);
    assert_eq!(rows[0].3, "scheduled");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id = $1")
            .bind(execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        if status == "succeeded" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "recovered occurrence did not complete"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
