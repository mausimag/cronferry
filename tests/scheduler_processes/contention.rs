use std::time::Duration;

use serde_json::{Value, json};
use sqlx::{PgPool, types::Uuid};

use crate::common::{
    API_KEY, ObservationSink, current_database, database_url_for, insert_job, spawn_replica,
    valid_leader, wait_for_api_base, wait_for_leader, wait_for_log, wait_for_log_containing,
    wait_for_registered_node,
};

async fn create_job_via_api(
    client: &reqwest::Client,
    base: &str,
    name: &str,
    schedule: &str,
    url: &str,
) -> Uuid {
    let response = client
        .post(format!("{base}/v1/jobs"))
        .header("x-api-key", API_KEY)
        .header("content-type", "application/json")
        .body(
            json!({
                "name": name,
                "schedule": schedule,
                "timezone": "UTC",
                "url": url,
                "method": "POST",
                "timeout_seconds": 5,
                "max_attempts": 1,
                "retry_backoff_seconds": 0
            })
            .to_string(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let body: Value = crate::common::response_json(response).await;
    Uuid::parse_str(body["id"].as_str().unwrap()).unwrap()
}

async fn trigger_job(client: &reqwest::Client, base: &str, job_id: Uuid) {
    let response = client
        .post(format!("{base}/v1/jobs/{job_id}/trigger"))
        .header("x-api-key", API_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
}

#[sqlx::test(migrations = "./migrations")]
async fn blocked_coordination_keeps_delivery_and_api_available(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let replica = spawn_replica(&database_url, "blocked-coordination", &[]);
    wait_for_registered_node(&replica, Duration::from_secs(5)).await;
    let base = wait_for_api_base(&replica, Duration::from_secs(5)).await;
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;

    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR UPDATE")
        .execute(&mut *lock)
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let job_id = create_job_via_api(
        &client,
        &base,
        "blocked-coordination-job",
        "0 0 0 1 1 *",
        &format!("{}/blocked", sink.base_url),
    )
    .await;
    trigger_job(&client, &base, job_id).await;
    let observations = sink.wait_for_count(1, Duration::from_secs(5)).await;
    assert_eq!(observations[0].path, "/blocked");

    let warning =
        wait_for_log_containing(&replica, "Scheduler coordination", Duration::from_secs(6)).await;
    assert!(
        crate::common::log_message(&warning).contains("coordination"),
        "{warning}"
    );

    let response = client
        .get(format!("{base}/v1/nodes"))
        .header("x-api-key", API_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    lock.commit().await.unwrap();
    wait_for_log(
        &replica,
        "Scheduler leadership confirmed; resuming",
        Duration::from_secs(8),
    )
    .await;

    let current = valid_leader(&pool).await.expect("leader still valid");
    assert_eq!(current.node_id, leader.node_id);
    assert_eq!(current.epoch, leader.epoch);
    assert_eq!(current.promoted_at, leader.promoted_at);
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE job_id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "succeeded");
}

mod faults {
    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore]
    async fn blocked_coordination_uncertain_renewal_preserves_progress_without_duplicates(
        pool: PgPool,
    ) {
        let database_url = database_url_for(
            &std::env::var("DATABASE_URL").unwrap(),
            &current_database(&pool).await,
        );
        let sink = ObservationSink::start().await;
        let job_id = insert_job(
            &pool,
            "uncertain-renewal",
            "* * * * * *",
            &format!("{}/uncertain", sink.base_url),
        )
        .await;
        let replica = spawn_replica(&database_url, "uncertain-renewal", &[]);
        wait_for_registered_node(&replica, Duration::from_secs(5)).await;
        wait_for_leader(&pool, Duration::from_secs(5)).await;
        sink.wait_for_at_least(1, Duration::from_secs(8)).await;
        let leader = valid_leader(&pool).await.unwrap();

        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR UPDATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        wait_for_log_containing(&replica, "Scheduler coordination", Duration::from_secs(6)).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        lock.commit().await.unwrap();
        wait_for_log(
            &replica,
            "Scheduler leadership confirmed; resuming",
            Duration::from_secs(8),
        )
        .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM job_executions
                 WHERE job_id = $1 AND status = 'succeeded'",
            )
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            if count >= 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "scheduling did not resume after uncertain renewal"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let current = valid_leader(&pool).await.unwrap();
        assert_eq!(current.node_id, leader.node_id);
        assert_eq!(current.epoch, leader.epoch);
        assert_eq!(current.promoted_at, leader.promoted_at);
        let duplicates: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT scheduled_at FROM job_executions
                 WHERE job_id = $1 AND trigger_kind = 'scheduled'
                 GROUP BY scheduled_at HAVING count(*) > 1
             ) duplicates",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(duplicates, 0);
        let observations = sink.observations();
        let unique: std::collections::HashSet<Uuid> = observations
            .iter()
            .map(|observation| observation.key)
            .collect();
        assert_eq!(unique.len(), observations.len());
    }
}
