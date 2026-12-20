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
use serde_json::{Value, json};
use sqlx::{PgPool, types::Uuid};

use crate::common::{
    API_KEY, Observation, current_database, database_url_for, live_nodes, send_sigterm,
    spawn_replica, wait_for_api_base, wait_for_leader, wait_for_process_exit,
    wait_for_registered_node,
};

#[derive(Clone)]
struct GateState {
    observations: Arc<Mutex<Vec<Observation>>>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

struct GateTarget {
    base_url: String,
    observations: Arc<Mutex<Vec<Observation>>>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for GateTarget {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl GateTarget {
    async fn start() -> Self {
        let observations = Arc::new(Mutex::new(Vec::new()));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let state = GateState {
            observations: observations.clone(),
            started: started.clone(),
            release: release.clone(),
        };
        let app = Router::new().fallback(gate_handler).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url: format!("http://localhost:{port}"),
            observations,
            started,
            release,
            task,
        }
    }

    fn observations(&self) -> Vec<Observation> {
        self.observations.lock().unwrap().clone()
    }
}

async fn gate_handler(State(state): State<GateState>, headers: HeaderMap, uri: Uri) -> StatusCode {
    let Some(key) = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
    else {
        return StatusCode::BAD_REQUEST;
    };
    state.observations.lock().unwrap().push(Observation {
        key,
        path: uri.path().to_owned(),
    });
    state.started.notify_one();
    state.release.notified().await;
    StatusCode::OK
}

#[derive(Clone)]
struct KillState {
    calls: Arc<AtomicUsize>,
    observations: Arc<Mutex<Vec<Observation>>>,
    started: Arc<tokio::sync::Notify>,
}

struct KillTarget {
    base_url: String,
    observations: Arc<Mutex<Vec<Observation>>>,
    started: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for KillTarget {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl KillTarget {
    async fn start() -> Self {
        let calls = Arc::new(AtomicUsize::new(0));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let started = Arc::new(tokio::sync::Notify::new());
        let state = KillState {
            calls,
            observations: observations.clone(),
            started: started.clone(),
        };
        let app = Router::new().fallback(kill_handler).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url: format!("http://localhost:{port}"),
            observations,
            started,
            task,
        }
    }

    fn observations(&self) -> Vec<Observation> {
        self.observations.lock().unwrap().clone()
    }
}

async fn kill_handler(State(state): State<KillState>, headers: HeaderMap, uri: Uri) -> StatusCode {
    let Some(key) = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
    else {
        return StatusCode::BAD_REQUEST;
    };
    state.observations.lock().unwrap().push(Observation {
        key,
        path: uri.path().to_owned(),
    });
    if state.calls.fetch_add(1, Ordering::SeqCst) == 0 {
        state.started.notify_one();
        std::future::pending::<()>().await;
    }
    StatusCode::OK
}

async fn create_job(client: &reqwest::Client, base: &str, name: &str, url: &str) -> Uuid {
    let response = client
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
                "timeout_seconds": 30,
                "max_attempts": 3,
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

async fn trigger(client: &reqwest::Client, base: &str, job_id: Uuid) {
    let response = client
        .post(format!("{base}/v1/jobs/{job_id}/trigger"))
        .header("x-api-key", API_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
}

async fn wait_for_execution_status(pool: &PgPool, id: Uuid, status: &str, timeout: Duration) {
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

#[sqlx::test(migrations = "./migrations")]
async fn slow_delivery_survives_scale_in_without_stolen_claim(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let target = GateTarget::start().await;
    let mut first = spawn_replica(&database_url, "scale-a", &[]);
    let mut second = spawn_replica(&database_url, "scale-b", &[]);
    let first_node = wait_for_registered_node(&first, Duration::from_secs(5)).await;
    let _second_node = wait_for_registered_node(&second, Duration::from_secs(5)).await;
    let first_base = wait_for_api_base(&first, Duration::from_secs(5)).await;
    wait_for_leader(&pool, Duration::from_secs(5)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if live_nodes(&pool).await.len() == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "both replicas did not register"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let client = reqwest::Client::new();
    let job_id = create_job(
        &client,
        &first_base,
        "scale-in-slow-job",
        &format!("{}/slow", target.base_url),
    )
    .await;
    trigger(&client, &first_base, job_id).await;
    tokio::time::timeout(Duration::from_secs(5), target.started.notified())
        .await
        .expect("slow delivery did not start");
    let observations = target.observations();
    assert_eq!(observations.len(), 1);
    let execution_id = observations[0].key;
    let claim_before: (String, i32, Option<Uuid>) = sqlx::query_as(
        "SELECT status, attempt, claim_token FROM job_executions
         WHERE id = $1 AND job_id = $2",
    )
    .bind(execution_id)
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(claim_before.0, "running");
    assert_eq!(claim_before.1, 1);
    assert!(claim_before.2.is_some());

    send_sigterm(&second);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let claim_during: (String, i32, Option<Uuid>) =
        sqlx::query_as("SELECT status, attempt, claim_token FROM job_executions WHERE id = $1")
            .bind(execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(claim_during, claim_before, "live claim must not be stolen");
    assert_eq!(target.observations().len(), 1);

    target.release.notify_one();
    wait_for_execution_status(&pool, execution_id, "succeeded", Duration::from_secs(5)).await;
    let status = wait_for_process_exit(&mut second, Duration::from_secs(5)).await;
    assert!(
        status.success(),
        "graceful scale-in replica must exit cleanly"
    );
    assert!(first.child.try_wait().unwrap().is_none());
    let attempts: (i32, i64) =
        sqlx::query_as("SELECT attempt, job_version FROM job_executions WHERE id = $1")
            .bind(execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, (1, 1));
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE job_id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(target.observations().len(), 1);
    assert_eq!(target.observations()[0].path, "/slow");
    let _ = first_node;
}

#[sqlx::test(migrations = "./migrations")]
async fn killed_worker_after_acceptance_recovers_unknown_without_replay(pool: PgPool) {
    let database_url = database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &current_database(&pool).await,
    );
    let target = KillTarget::start().await;
    let envs = [("EXECUTOR_LEASE_SECONDS", "4")];
    let mut first = spawn_replica(&database_url, "kill-a", &envs);
    wait_for_registered_node(&first, Duration::from_secs(5)).await;
    let first_base = wait_for_api_base(&first, Duration::from_secs(5)).await;

    let client = reqwest::Client::new();
    let job_id = create_job(
        &client,
        &first_base,
        "kill-ambiguous-job",
        &format!("{}/kill", target.base_url),
    )
    .await;
    trigger(&client, &first_base, job_id).await;
    tokio::time::timeout(Duration::from_secs(5), target.started.notified())
        .await
        .expect("delivery did not start");
    let execution_id = target.observations()[0].key;
    let running: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id = $1")
        .bind(execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(running, "running");
    first.stop();

    let second = spawn_replica(&database_url, "kill-b", &envs);
    wait_for_registered_node(&second, Duration::from_secs(5)).await;
    let second_base = wait_for_api_base(&second, Duration::from_secs(5)).await;
    wait_for_execution_status(&pool, execution_id, "unknown", Duration::from_secs(12)).await;
    let row: (String, Option<String>, i32) = sqlx::query_as(
        "SELECT status, termination_reason, attempt FROM job_executions WHERE id = $1",
    )
    .bind(execution_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row, ("unknown".into(), Some("lease_expired".into()), 1));
    assert_eq!(target.observations().len(), 1);
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        target.observations().len(),
        1,
        "ambiguous request must not replay"
    );

    trigger(&client, &second_base, job_id).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if target.observations().len() == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "manual recovery request was not delivered"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let observations = target.observations();
    assert_eq!(observations[0].key, execution_id);
    assert_ne!(observations[1].key, execution_id);
    assert_eq!(observations[0].path, "/kill");
    assert_eq!(observations[1].path, "/kill");
    wait_for_execution_status(
        &pool,
        observations[1].key,
        "succeeded",
        Duration::from_secs(5),
    )
    .await;
    let statuses: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT id, status FROM job_executions WHERE job_id = $1 ORDER BY created_at, id",
    )
    .bind(job_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(statuses.len(), 2);
    assert!(
        statuses
            .iter()
            .any(|(id, status)| *id == execution_id && status == "unknown")
    );
    assert!(
        statuses
            .iter()
            .any(|(id, status)| *id == observations[1].key && status == "succeeded")
    );
}
