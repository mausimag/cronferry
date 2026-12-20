use super::*;

#[derive(sqlx::FromRow)]
struct AttemptResult {
    attempt: i32,
    status: String,
    http_status_code: Option<i16>,
    duration_ms: Option<i64>,
    error_code: Option<String>,
    termination_reason: Option<String>,
}

#[derive(Clone)]
struct CapturedWriter(Arc<Mutex<Vec<u8>>>);

struct CapturedGuard(Arc<Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedWriter {
    type Writer = CapturedGuard;

    fn make_writer(&'a self) -> Self::Writer {
        CapturedGuard(self.0.clone())
    }
}

impl std::io::Write for CapturedGuard {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn captured_logs() -> &'static Arc<Mutex<Vec<u8>>> {
    static CAPTURED: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();

    CAPTURED.get_or_init(|| {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(CapturedWriter(captured.clone()))
            .with_max_level(tracing::Level::DEBUG)
            .json()
            .finish();
        let _ = tracing::subscriber::set_global_default(subscriber);
        captured
    })
}

fn captured_logs_for(id: Uuid) -> String {
    let captured = captured_logs().lock().unwrap();
    let marker = id.to_string();

    String::from_utf8_lossy(&captured)
        .lines()
        .filter(|line| line.contains(&marker))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn small_response_bodies_allow_http_connection_reuse() {
    use axum::{extract::ConnectInfo, routing::post};

    let (sender, mut receiver) = tokio::sync::mpsc::channel(2);
    let app = axum::Router::new().route(
        "/",
        post(move |ConnectInfo(peer): ConnectInfo<SocketAddr>| {
            let sender = sender.clone();
            async move {
                sender.send(peer).await.unwrap();
                "non-empty response body"
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let runtime = ExecutorRuntime::new(ExecutorConfig::default());

    for _ in 0..2 {
        let claim = Claim {
            id: Uuid::now_v7(),
            token: Uuid::new_v4(),
            attempt: 1,
            config: serde_json::json!({"url": url, "method": "POST", "timeout_seconds": 5}),
        };
        assert_eq!(deliver(&claim, true, &runtime).await.unwrap(), 200);
    }

    let first = receiver.recv().await.unwrap();
    let second = receiver.recv().await.unwrap();
    assert_eq!(
        first, second,
        "both requests should use the same TCP connection"
    );
    assert_eq!(runtime.clients.lock().unwrap().len(), 1);
    server.abort();
}

async fn create_execution(pool: &PgPool, url: &str, attempts: i32) -> Uuid {
    let job = Uuid::new_v4();
    let id = Uuid::new_v4();

    sqlx::query(
        "INSERT INTO jobs(id,name,schedule,timezone,url)
         VALUES($1,'fixture','* * * * *','UTC',$2)",
    )
    .bind(job)
    .bind(url)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, request_config
         ) VALUES ($1, $2, 1, now(), 'pending', $3)",
    )
    .bind(id)
    .bind(job)
    .bind(serde_json::json!({
        "url": url,
        "method": "POST",
        "timeout_seconds": 1,
        "max_attempts": attempts,
        "retry_backoff_seconds": 0,
    }))
    .execute(pool)
    .await
    .unwrap();

    id
}

#[sqlx::test(migrations = "./migrations")]
async fn retries_are_persistent_and_keep_execution_id(pool: PgPool) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let received = calls.clone();
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let received = received.clone();
            async move {
                if received.fetch_add(1, Ordering::SeqCst) == 0 {
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                } else {
                    axum::http::StatusCode::OK
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 2).await;
    let first = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    let runtime = Arc::new(ExecutorRuntime::new(ExecutorConfig::default()));
    execute_with_policy(pool.clone(), first, true, runtime.clone()).await;
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "retry_pending");
    let second = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(second.id, id);
    assert_eq!(second.attempt, 2);
    execute_with_policy(pool.clone(), second, true, runtime).await;
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "succeeded");
    let attempts: Vec<AttemptResult> = sqlx::query_as(
        "SELECT attempt, status, http_status_code, duration_ms, error_code, termination_reason
         FROM execution_attempts WHERE execution_id=$1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].status, "retry_pending");
    assert_eq!(attempts[0].http_status_code, Some(503));
    assert!(attempts[0].duration_ms.is_some());
    assert_eq!(attempts[0].error_code.as_deref(), Some("http_retryable"));
    assert_eq!(attempts[1].attempt, 2);
    assert_eq!(attempts[1].status, "succeeded");
    assert_eq!(attempts[1].http_status_code, Some(200));
    assert!(attempts[1].duration_ms.is_some());
    assert_eq!(attempts[1].error_code, None);
    assert_eq!(attempts[1].termination_reason, None);
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn retry_claim_clears_stale_results_before_lease_recovery(pool: PgPool) {
    use chrono::{DateTime, Utc};

    let app = axum::Router::new().route(
        "/",
        axum::routing::post(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 2).await;
    let runtime = Arc::new(ExecutorRuntime::new(ExecutorConfig::default()));

    let first = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    execute_with_policy(pool.clone(), first, true, runtime).await;

    let second = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(second.id, id);
    assert_eq!(second.attempt, 2);

    let running = sqlx::query(
        "SELECT status, http_status_code, duration_ms, error_code, error_message,
                termination_reason, finished_at, next_attempt_at
         FROM job_executions WHERE id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(running.get::<String, _>("status"), "running");
    assert_eq!(running.get::<Option<i16>, _>("http_status_code"), None);
    assert_eq!(running.get::<Option<i64>, _>("duration_ms"), None);
    assert_eq!(running.get::<Option<String>, _>("error_code"), None);
    assert_eq!(running.get::<Option<String>, _>("error_message"), None);
    assert_eq!(running.get::<Option<String>, _>("termination_reason"), None);
    assert_eq!(running.get::<Option<DateTime<Utc>>, _>("finished_at"), None);
    assert_eq!(
        running.get::<Option<DateTime<Utc>>, _>("next_attempt_at"),
        None
    );

    sqlx::query("UPDATE job_executions SET lease_until=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let (shutdown, receiver) = watch::channel(false);
    let task = tokio::spawn(run(pool.clone(), receiver, ExecutorConfig::default()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: String =
                sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if status == "unknown" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();

    let attempts: Vec<AttemptResult> = sqlx::query_as(
        "SELECT attempt, status, http_status_code, duration_ms, error_code, termination_reason
         FROM execution_attempts WHERE execution_id=$1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].status, "retry_pending");
    assert_eq!(attempts[0].http_status_code, Some(503));
    assert!(attempts[0].duration_ms.is_some());
    assert_eq!(attempts[0].error_code.as_deref(), Some("http_retryable"));

    assert_eq!(attempts[1].attempt, 2);
    assert_eq!(attempts[1].status, "unknown");
    assert_eq!(attempts[1].http_status_code, None);
    assert_eq!(attempts[1].duration_ms, None);
    assert_eq!(attempts[1].error_code, None);
    assert_eq!(
        attempts[1].termination_reason.as_deref(),
        Some("lease_expired")
    );
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn shutdown_interruption_clears_previous_retry_results(pool: PgPool) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let received = calls.clone();
    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(1);
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let received = received.clone();
            let started_tx = started_tx.clone();
            async move {
                if received.fetch_add(1, Ordering::SeqCst) == 0 {
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                } else {
                    let _ = started_tx.send(()).await;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    axum::http::StatusCode::OK
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 2).await;
    let runtime = Arc::new(ExecutorRuntime::new(ExecutorConfig::default()));

    let first = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    execute_with_policy(pool.clone(), first, true, runtime).await;

    let (shutdown, mut receiver) = watch::channel(false);
    let worker_pool = pool.clone();
    let worker = tokio::spawn(async move {
        let mut config = ExecutorConfig::default();
        config.drain_timeout = Duration::from_millis(100);
        run_with_policy(
            worker_pool,
            &mut receiver,
            true,
            Arc::new(ExecutorRuntime::new(config)),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .unwrap()
        .unwrap();
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap();

    let attempts: Vec<AttemptResult> = sqlx::query_as(
        "SELECT attempt, status, http_status_code, duration_ms, error_code, termination_reason
         FROM execution_attempts WHERE execution_id=$1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].status, "retry_pending");
    assert_eq!(attempts[0].http_status_code, Some(503));
    assert!(attempts[0].duration_ms.is_some());
    assert_eq!(attempts[0].error_code.as_deref(), Some("http_retryable"));

    assert_eq!(attempts[1].attempt, 2);
    assert_eq!(attempts[1].status, "interrupted");
    assert_eq!(attempts[1].http_status_code, None);
    assert_eq!(attempts[1].duration_ms, None);
    assert_eq!(attempts[1].error_code, None);
    assert_eq!(
        attempts[1].termination_reason.as_deref(),
        Some("shutdown_deadline")
    );
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn delayed_completion_cannot_overwrite_new_owner_or_report_success(pool: PgPool) {
    use chrono::{DateTime, Utc};

    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(1);
    let release = Arc::new(tokio::sync::Notify::new());
    let release_for_handler = release.clone();
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let started_tx = started_tx.clone();
            let release = release_for_handler.clone();
            async move {
                let _ = started_tx.send(()).await;
                release.notified().await;
                axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 1).await;
    let old = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    let old_token = old.token;
    let runtime = Arc::new(ExecutorRuntime::new(ExecutorConfig::default()));
    captured_logs();
    let task = tokio::spawn(execute_with_policy(pool.clone(), old, true, runtime));
    tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .unwrap()
        .unwrap();

    let new_token = Uuid::new_v4();
    let new_worker = Uuid::new_v4();
    let replaced = sqlx::query(
        "UPDATE job_executions
         SET claim_token = $2, worker_id = $3, attempt = attempt + 1,
             started_at = now(), heartbeat_at = now(),
             lease_until = now() + interval '60 seconds'
         WHERE id = $1 AND claim_token = $4",
    )
    .bind(id)
    .bind(new_token)
    .bind(new_worker)
    .bind(old_token)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(replaced.rows_affected(), 1);

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();

    let row = sqlx::query(
        "SELECT status, claim_token, worker_id, attempt, http_status_code, duration_ms,
                error_code, finished_at, next_attempt_at
         FROM job_executions WHERE id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("status"), "running");
    assert_eq!(row.get::<Option<Uuid>, _>("claim_token"), Some(new_token));
    assert_eq!(row.get::<Option<Uuid>, _>("worker_id"), Some(new_worker));
    assert_eq!(row.get::<i32, _>("attempt"), 2);
    assert_eq!(row.get::<Option<i16>, _>("http_status_code"), None);
    assert_eq!(row.get::<Option<i64>, _>("duration_ms"), None);
    assert_eq!(row.get::<Option<String>, _>("error_code"), None);
    assert_eq!(row.get::<Option<DateTime<Utc>>, _>("finished_at"), None);
    assert_eq!(row.get::<Option<DateTime<Utc>>, _>("next_attempt_at"), None);
    let history: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE execution_id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history, 0);

    let logs = captured_logs_for(id);
    assert!(!logs.contains("Execution attempt completed"), "{logs}");
    assert!(!logs.contains("Execution lease lost"), "{logs}");
    assert!(logs.contains("Execution ownership lost"), "{logs}");
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn normal_completion_records_one_attempt_and_reports_success_once(pool: PgPool) {
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(|| async { axum::http::StatusCode::OK }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 1).await;
    let work = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    let runtime = Arc::new(ExecutorRuntime::new(ExecutorConfig::default()));
    captured_logs();
    execute_with_policy(pool.clone(), work, true, runtime).await;

    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "succeeded");
    let history: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE execution_id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history, 1);

    let logs = captured_logs_for(id);
    assert_eq!(
        logs.matches("Execution attempt completed").count(),
        1,
        "{logs}"
    );
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn timeout_becomes_unknown_without_retry(pool: PgPool) {
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(|| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            "ok"
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 3).await;
    let work = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    execute_with_policy(
        pool.clone(),
        work,
        true,
        Arc::new(ExecutorRuntime::new(ExecutorConfig::default())),
    )
    .await;
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "unknown");
    assert!(
        claim(
            &pool,
            Uuid::new_v4(),
            ExecutorConfig::default().lease_seconds
        )
        .await
        .unwrap()
        .is_none()
    );
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn expired_lease_is_recovered_and_old_claim_cannot_finish(pool: PgPool) {
    let id = create_execution(&pool, "http://127.0.0.1/", 1).await;
    let old = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    sqlx::query("UPDATE job_executions SET lease_until=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let (shutdown, receiver) = watch::channel(false);
    let task = tokio::spawn(run(pool.clone(), receiver, ExecutorConfig::default()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: String =
                sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if status == "unknown" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    execute_with_policy(
        pool.clone(),
        old,
        false,
        Arc::new(ExecutorRuntime::new(ExecutorConfig::default())),
    )
    .await;
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "unknown");
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn shutdown_deadline_interrupts_inflight_execution(pool: PgPool) {
    assert_eq!(status_after_drain_timeout(pool, false).await, "interrupted");
}

#[sqlx::test(migrations = "./migrations")]
async fn shutdown_leaves_expired_claim_for_recovery(pool: PgPool) {
    assert_eq!(status_after_drain_timeout(pool, true).await, "running");
}

async fn status_after_drain_timeout(pool: PgPool, expire_claim: bool) -> String {
    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(1);
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let started_tx = started_tx.clone();
            async move {
                let _ = started_tx.send(()).await;
                tokio::time::sleep(Duration::from_secs(10)).await;
                "ok"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 1).await;
    sqlx::query(
        "UPDATE job_executions
         SET request_config = jsonb_set(request_config, '{timeout_seconds}', '30')
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();

    let (shutdown, mut receiver) = watch::channel(false);
    let worker_pool = pool.clone();
    let worker = tokio::spawn(async move {
        let mut config = ExecutorConfig::default();
        config.drain_timeout = Duration::from_millis(100);
        config.max_concurrency = 1;
        config.poll_interval = Duration::from_secs(30);
        run_with_policy(
            worker_pool,
            &mut receiver,
            true,
            Arc::new(ExecutorRuntime::new(config)),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .unwrap()
        .unwrap();

    if expire_claim {
        sqlx::query("UPDATE job_executions SET lease_until = now() WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
    }

    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    server.abort();
    status
}

#[sqlx::test(migrations = "./migrations")]
async fn abrupt_worker_loss_is_recovered_after_lease_expiry(pool: PgPool) {
    let id = create_execution(&pool, "http://127.0.0.1/", 1).await;
    let old = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(old.id, id);
    sqlx::query("UPDATE job_executions SET lease_until=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let (shutdown, receiver) = watch::channel(false);
    let worker = tokio::spawn(run(pool.clone(), receiver, ExecutorConfig::default()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: String =
                sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if status == "unknown" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        claim(
            &pool,
            Uuid::new_v4(),
            ExecutorConfig::default().lease_seconds
        )
        .await
        .unwrap()
        .is_none()
    );
    shutdown.send(true).unwrap();
    worker.await.unwrap();
}

#[test]
fn blocks_special_destinations() {
    for ip in [
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.1",
        "::1",
        "::ffff:127.0.0.1",
        "fc00::1",
        "192.0.2.10",
        "198.18.0.1",
        "2001:db8::1",
        "2002:c000:0201::1",
        "3fff::1",
    ] {
        assert!(!permitted_ip(ip.parse().unwrap()), "{ip}");
    }
    assert!(permitted_ip("8.8.8.8".parse().unwrap()));
}

#[sqlx::test(migrations = "./migrations")]
async fn claims_are_exclusive_and_attempt_is_recorded(pool: PgPool) {
    let job = Uuid::new_v4();
    let execution = Uuid::new_v4();

    sqlx::query(
        "INSERT INTO jobs(id,name,schedule,timezone,url)
         VALUES($1,'fixture','* * * * *','UTC','http://127.0.0.1')",
    )
    .bind(job)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, request_config
         ) VALUES ($1, $2, 1, now(), 'pending', $3)",
    )
    .bind(execution)
    .bind(job)
    .bind(serde_json::json!({
        "url": "http://127.0.0.1",
        "method": "POST",
        "timeout_seconds": 1,
    }))
    .execute(&pool)
    .await
    .unwrap();

    let (a, b) = tokio::join!(
        claim(
            &pool,
            Uuid::new_v4(),
            ExecutorConfig::default().lease_seconds
        ),
        claim(
            &pool,
            Uuid::new_v4(),
            ExecutorConfig::default().lease_seconds
        )
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_ne!(a.is_some(), b.is_some());
    execute_with_policy(
        pool.clone(),
        a.or(b).unwrap(),
        false,
        Arc::new(ExecutorRuntime::new(ExecutorConfig::default())),
    )
    .await;
    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(execution)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "failed");
    let attempts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE execution_id=$1")
            .bind(execution)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn dropped_response_after_acceptance_is_unknown_without_replay(pool: PgPool) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let server_accepted = accepted.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            server_accepted.fetch_add(1, Ordering::SeqCst);
            let mut buffer = [0u8; 1024];
            let _ = stream.read(&mut buffer).await;
            drop(stream);
        }
    });

    let url = format!("http://127.0.0.1:{}/", address.port());
    let id = create_execution(&pool, &url, 3).await;
    let work = claim(
        &pool,
        Uuid::new_v4(),
        ExecutorConfig::default().lease_seconds,
    )
    .await
    .unwrap()
    .unwrap();
    execute_with_policy(
        pool.clone(),
        work,
        true,
        Arc::new(ExecutorRuntime::new(ExecutorConfig::default())),
    )
    .await;

    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "unknown");
    let result: (Option<i16>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT http_status_code, error_code, termination_reason
         FROM job_executions WHERE id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(result, (None, Some("unknown_outcome".into()), None));

    let attempts: Vec<AttemptResult> = sqlx::query_as(
        "SELECT attempt, status, http_status_code, duration_ms, error_code, termination_reason
         FROM execution_attempts WHERE execution_id=$1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].status, "unknown");
    assert_eq!(attempts[0].http_status_code, None);
    assert!(attempts[0].duration_ms.is_some());
    assert_eq!(attempts[0].error_code.as_deref(), Some("unknown_outcome"));
    assert_eq!(attempts[0].termination_reason, None);
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    assert!(
        claim(
            &pool,
            Uuid::new_v4(),
            ExecutorConfig::default().lease_seconds
        )
        .await
        .unwrap()
        .is_none()
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    server.abort();
}

#[sqlx::test(migrations = "./migrations")]
async fn lost_lease_during_delivery_cannot_complete_or_replay(pool: PgPool) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = calls.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(2);
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let calls = handler_calls.clone();
            let release = handler_release.clone();
            let started_tx = started_tx.clone();

            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = started_tx.send(()).await;
                release.notified().await;
                axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let id = create_execution(&pool, &url, 3).await;

    let lease_seconds = 4;
    let mut config = ExecutorConfig::default();
    config.lease_seconds = lease_seconds;
    let work = claim(&pool, Uuid::new_v4(), lease_seconds)
        .await
        .unwrap()
        .unwrap();
    captured_logs();
    let task = tokio::spawn(execute_with_policy(
        pool.clone(),
        work,
        true,
        Arc::new(ExecutorRuntime::new(config)),
    ));
    tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .unwrap()
        .unwrap();

    sqlx::query("UPDATE job_executions SET lease_until=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();

    let status: String = sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "running");
    let history: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE execution_id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history, 0);
    let logs = captured_logs_for(id);
    assert!(!logs.contains("Execution attempt completed"), "{logs}");

    let (shutdown, receiver) = watch::channel(false);
    let mut recovery_config = ExecutorConfig::default();
    recovery_config.poll_interval = Duration::from_millis(50);
    let recovery = tokio::spawn(run(pool.clone(), receiver, recovery_config));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: String =
                sqlx::query_scalar("SELECT status FROM job_executions WHERE id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if status == "unknown" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), recovery)
        .await
        .unwrap()
        .unwrap();

    let attempts: Vec<AttemptResult> = sqlx::query_as(
        "SELECT attempt, status, http_status_code, duration_ms, error_code, termination_reason
         FROM execution_attempts WHERE execution_id=$1 ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt, 1);
    assert_eq!(attempts[0].status, "unknown");
    assert_eq!(attempts[0].http_status_code, None);
    assert_eq!(attempts[0].duration_ms, None);
    assert_eq!(attempts[0].error_code, None);
    assert_eq!(
        attempts[0].termination_reason.as_deref(),
        Some("lease_expired")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        claim(&pool, Uuid::new_v4(), lease_seconds)
            .await
            .unwrap()
            .is_none()
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();
}
