use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, Uri},
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, types::Uuid};

use crate::common::{
    API_KEY, Observation, ObservationSink, current_database, database_url_for, insert_job,
    insert_job_with, spawn_replica, wait_for_api_base, wait_for_leader, wait_for_registered_node,
};

#[derive(Clone)]
struct TargetState {
    calls: Arc<AtomicUsize>,
    observations: Arc<Mutex<Vec<Observation>>>,
}

struct Target {
    base_url: String,
    observations: Arc<Mutex<Vec<Observation>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Target {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Target {
    async fn from_router(app: Router, observations: Arc<Mutex<Vec<Observation>>>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url: format!("http://localhost:{port}"),
            observations,
            task,
        }
    }

    fn observations(&self) -> Vec<Observation> {
        self.observations.lock().unwrap().clone()
    }

    async fn wait_for_count(&self, expected: usize, timeout: Duration) -> Vec<Observation> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let observations = self.observations();
            if observations.len() == expected {
                return observations;
            }
            assert!(
                observations.len() < expected,
                "unexpected extra requests: {observations:?}"
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected {expected} requests, saw {observations:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

fn record_observation(
    state: &TargetState,
    headers: &HeaderMap,
    uri: &Uri,
) -> Result<(), StatusCode> {
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    state.observations.lock().unwrap().push(Observation {
        key,
        path: uri.path().to_owned(),
    });
    Ok(())
}

async fn retry_handler(
    State(state): State<TargetState>,
    headers: HeaderMap,
    uri: Uri,
) -> StatusCode {
    if record_observation(&state, &headers, &uri).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    if state.calls.fetch_add(1, Ordering::SeqCst) == 0 {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    }
}

async fn slow_handler(
    State(state): State<TargetState>,
    headers: HeaderMap,
    uri: Uri,
) -> StatusCode {
    if record_observation(&state, &headers, &uri).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    StatusCode::OK
}

async fn ambiguous_handler(
    State(state): State<TargetState>,
    headers: HeaderMap,
    uri: Uri,
) -> StatusCode {
    if record_observation(&state, &headers, &uri).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    if state.calls.fetch_add(1, Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    StatusCode::OK
}

fn request_config(
    url: &str,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
) -> Value {
    json!({
        "url": url,
        "method": "POST",
        "headers": {},
        "query_params": {},
        "body": null,
        "timeout_seconds": timeout_seconds,
        "max_attempts": max_attempts,
        "retry_backoff_seconds": retry_backoff_seconds,
    })
}

async fn insert_pending_execution(
    pool: &PgPool,
    job_id: Uuid,
    url: &str,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
) -> Uuid {
    let id = Uuid::now_v7();
    let at: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, next_attempt_at,
             request_config, trigger_kind
         ) VALUES ($1, $2, 1, $3, 'pending', $3, $4, 'manual')",
    )
    .bind(id)
    .bind(job_id)
    .bind(at)
    .bind(request_config(
        url,
        timeout_seconds,
        max_attempts,
        retry_backoff_seconds,
    ))
    .execute(pool)
    .await
    .unwrap();
    id
}

async fn wait_for_status(pool: &PgPool, id: Uuid, status: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let current: Option<String> =
            sqlx::query_scalar("SELECT status FROM job_executions WHERE id = $1")
                .bind(id)
                .fetch_optional(pool)
                .await
                .unwrap();
        if current.as_deref() == Some(status) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "execution {id} did not reach {status}, saw {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn api_trigger(client: &reqwest::Client, base: &str, job_id: Uuid) -> reqwest::Response {
    client
        .post(format!("{base}/v1/jobs/{job_id}/trigger"))
        .header("x-api-key", API_KEY)
        .send()
        .await
        .unwrap()
}

async fn create_job(
    client: &reqwest::Client,
    base: &str,
    name: &str,
    url: &str,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
) -> reqwest::Response {
    client
        .post(format!("{base}/v1/jobs"))
        .header("x-api-key", API_KEY)
        .header("content-type", "application/json")
        .body(
            json!({
                "name": name,
                "schedule": "0 0 0 1 1 *",
                "timezone": "UTC",
                "url": url,
                "method": "POST",
                "timeout_seconds": timeout_seconds,
                "max_attempts": max_attempts,
                "retry_backoff_seconds": retry_backoff_seconds,
            })
            .to_string(),
        )
        .send()
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn pending_and_retry_work_survive_restart(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let state = TargetState {
        calls: Arc::new(AtomicUsize::new(0)),
        observations: Arc::new(Mutex::new(Vec::new())),
    };
    let observations = state.observations.clone();
    let app = Router::new().fallback(retry_handler).with_state(state);
    let target = Target::from_router(app, observations).await;
    let job_id = insert_job_with(
        &pool,
        "retry-restart-job",
        "0 0 0 1 1 *",
        &format!("{}/retry", target.base_url),
        5,
        2,
        2,
    )
    .await;
    let execution_id = insert_pending_execution(
        &pool,
        job_id,
        &format!("{}/retry", target.base_url),
        5,
        2,
        2,
    )
    .await;

    let mut first = spawn_replica(&database_url, "retry-a", &[]);
    wait_for_status(&pool, execution_id, "retry_pending", Duration::from_secs(5)).await;
    target.wait_for_count(1, Duration::from_secs(5)).await;
    first.stop();

    let second = spawn_replica(&database_url, "retry-b", &[]);
    wait_for_status(&pool, execution_id, "succeeded", Duration::from_secs(8)).await;
    let observations = target.wait_for_count(2, Duration::from_secs(5)).await;
    assert_eq!(observations[0].key, execution_id);
    assert_eq!(observations[1].key, execution_id);
    assert_eq!(observations[0].path, "/retry");
    assert_eq!(observations[1].path, "/retry");

    let row: (String, i32, i64) =
        sqlx::query_as("SELECT status, attempt, job_version FROM job_executions WHERE id = $1")
            .bind(execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row, ("succeeded".into(), 2, 1));
    let attempts: Vec<(i32, String, Option<i16>)> = sqlx::query_as(
        "SELECT attempt, status, http_status_code
         FROM execution_attempts WHERE execution_id = $1 ORDER BY attempt",
    )
    .bind(execution_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        attempts,
        vec![
            (1, "retry_pending".into(), Some(503)),
            (2, "succeeded".into(), Some(200))
        ]
    );
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM job_executions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(total, 1);
    let _ = second;
}

#[sqlx::test(migrations = "./migrations")]
async fn invalid_stored_schedule_does_not_block_healthy_jobs(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    sqlx::query(
        "INSERT INTO jobs (id, name, schedule, timezone, url)
         VALUES ($1, 'bad-stored', '0 0 31 2 *', 'UTC', 'http://localhost:1/')",
    )
    .bind(Uuid::now_v7())
    .execute(&pool)
    .await
    .unwrap();
    let healthy = insert_job(
        &pool,
        "healthy-stored",
        "* * * * * *",
        &format!("{}/healthy", sink.base_url),
    )
    .await;
    let replica = spawn_replica(&database_url, "invalid-stored", &[]);
    wait_for_registered_node(&replica, Duration::from_secs(5)).await;
    wait_for_leader(&pool, Duration::from_secs(5)).await;
    let observations = sink.wait_for_at_least(1, Duration::from_secs(8)).await;
    assert_eq!(observations[0].path, "/healthy");
    let healthy_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
            .bind(healthy)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(healthy_rows >= 1);
    let invalid_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job_executions
         WHERE job_id = (SELECT id FROM jobs WHERE name = 'bad-stored')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(invalid_rows, 0);
    crate::common::wait_for_log_containing(&replica, "Skipping job with", Duration::from_secs(2))
        .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn overloaded_executor_backlog_does_not_block_scheduling(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let state = TargetState {
        calls: Arc::new(AtomicUsize::new(0)),
        observations: Arc::new(Mutex::new(Vec::new())),
    };
    let observations = state.observations.clone();
    let app = Router::new().fallback(slow_handler).with_state(state);
    let target = Target::from_router(app, observations).await;
    let job_id = insert_job_with(
        &pool,
        "overload-job",
        "* * * * * *",
        &format!("{}/overload", target.base_url),
        5,
        1,
        0,
    )
    .await;
    let mut manual_ids = Vec::new();
    for _ in 0..10 {
        manual_ids.push(
            insert_pending_execution(
                &pool,
                job_id,
                &format!("{}/overload", target.base_url),
                5,
                1,
                0,
            )
            .await,
        );
    }

    let replica = spawn_replica(
        &database_url,
        "overload",
        &[("EXECUTOR_MAX_CONCURRENCY", "1")],
    );
    wait_for_registered_node(&replica, Duration::from_secs(5)).await;
    wait_for_leader(&pool, Duration::from_secs(5)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let scheduled: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM job_executions
             WHERE job_id = $1 AND trigger_kind = 'scheduled'",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        if scheduled >= 1 {
            let completed_manual: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM job_executions
                 WHERE job_id = $1 AND trigger_kind = 'manual' AND status = 'succeeded'",
            )
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                completed_manual < 10,
                "scheduler waited for the overloaded executor"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduler did not materialize while executor was overloaded"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let unfinished: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM job_executions
             WHERE job_id = $1 AND status NOT IN ('succeeded', 'failed', 'unknown', 'interrupted')",
        )
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        if unfinished == 0 && target.observations().len() >= 11 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "overloaded backlog did not drain"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for id in manual_ids {
        let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "succeeded");
    }
    let observations = target.observations();
    let unique: std::collections::HashSet<Uuid> = observations
        .iter()
        .map(|observation| observation.key)
        .collect();
    assert_eq!(unique.len(), observations.len());
}

#[sqlx::test(migrations = "./migrations")]
async fn ambiguous_delivery_is_not_replayed_and_manual_recovery_runs_on_worker(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let state = TargetState {
        calls: Arc::new(AtomicUsize::new(0)),
        observations: Arc::new(Mutex::new(Vec::new())),
    };
    let observations = state.observations.clone();
    let app = Router::new().fallback(ambiguous_handler).with_state(state);
    let target = Target::from_router(app, observations).await;
    let first = spawn_replica(&database_url, "ambiguous-a", &[]);
    let second = spawn_replica(&database_url, "ambiguous-b", &[]);
    let first_node = wait_for_registered_node(&first, Duration::from_secs(5)).await;
    let second_node = wait_for_registered_node(&second, Duration::from_secs(5)).await;
    let first_base = wait_for_api_base(&first, Duration::from_secs(5)).await;
    let second_base = wait_for_api_base(&second, Duration::from_secs(5)).await;
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    let worker_base = if leader.node_id == first_node {
        &second_base
    } else {
        assert_eq!(leader.node_id, second_node);
        &first_base
    };

    let client = reqwest::Client::new();
    let response = create_job(
        &client,
        worker_base,
        "ambiguous-job",
        &format!("{}/ambiguous", target.base_url),
        1,
        3,
        0,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let job_id = Uuid::parse_str(
        crate::common::response_json(response).await["id"]
            .as_str()
            .unwrap(),
    )
    .unwrap();

    let response = api_trigger(&client, worker_base, job_id).await;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    wait_for_status(
        &pool,
        {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(id) = sqlx::query_scalar::<_, Uuid>(
                    "SELECT id FROM job_executions WHERE job_id = $1 LIMIT 1",
                )
                .bind(job_id)
                .fetch_optional(&pool)
                .await
                .unwrap()
                {
                    break id;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "manual execution missing"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
        "unknown",
        Duration::from_secs(8),
    )
    .await;

    let first_execution: (Uuid, String, i32, Option<String>) = sqlx::query_as(
        "SELECT id, status, attempt, error_code FROM job_executions WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(first_execution.1, "unknown");
    assert_eq!(first_execution.2, 1);
    assert_eq!(first_execution.3.as_deref(), Some("unknown_outcome"));
    target.wait_for_count(1, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        target.observations().len(),
        1,
        "unknown must not be replayed"
    );
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(total, 1);

    let response = api_trigger(&client, worker_base, job_id).await;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let observations = target.wait_for_count(2, Duration::from_secs(5)).await;
    let second_execution: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM job_executions WHERE job_id = $1 AND id <> $2")
            .bind(job_id)
            .bind(first_execution.0)
            .fetch_optional(&pool)
            .await
            .unwrap();
    let second_execution = second_execution.expect("manual recovery execution exists");
    assert_ne!(second_execution, first_execution.0);
    assert_eq!(observations[0].key, first_execution.0);
    assert_eq!(observations[1].key, second_execution);
    wait_for_status(&pool, second_execution, "succeeded", Duration::from_secs(5)).await;
    assert_eq!(observations[0].path, "/ambiguous");
    assert_eq!(observations[1].path, "/ambiguous");
}

mod soak {
    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore]
    async fn scheduled_delivery_soak(pool: PgPool) {
        let seconds = std::env::var("SOAK_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(3600);
        let database_url = database_url_for(
            &std::env::var("DATABASE_URL").unwrap(),
            &current_database(&pool).await,
        );
        let sink = ObservationSink::start().await;
        let job_id = insert_job(
            &pool,
            "soak-job",
            "* * * * * *",
            &format!("{}/soak", sink.base_url),
        )
        .await;
        let first = spawn_replica(&database_url, "soak-a", &[]);
        let second = spawn_replica(&database_url, "soak-b", &[]);
        wait_for_registered_node(&first, Duration::from_secs(5)).await;
        wait_for_registered_node(&second, Duration::from_secs(5)).await;
        wait_for_leader(&pool, Duration::from_secs(5)).await;
        sink.wait_for_count(1, Duration::from_secs(10)).await;

        tokio::time::sleep(Duration::from_secs(seconds)).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let rows: Vec<(Uuid, String)> =
                sqlx::query_as("SELECT id, status FROM job_executions WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let observations = sink.observations();
            let all_terminal = rows.iter().all(|(_, status)| status == "succeeded");
            if rows.len() >= seconds as usize && all_terminal && observations.len() == rows.len() {
                let row_ids: std::collections::HashSet<Uuid> =
                    rows.iter().map(|(id, _)| *id).collect();
                let observation_ids: std::collections::HashSet<Uuid> = observations
                    .iter()
                    .map(|observation| observation.key)
                    .collect();
                assert_eq!(row_ids, observation_ids);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "soak deliveries did not settle"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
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
    }
}
