// Integration-test helpers are not recognized by Clippy's allow-unwrap-in-tests.
#![cfg_attr(test, allow(clippy::unwrap_used))]

#[path = "scheduler_processes/common.rs"]
mod common;

#[path = "scheduler_processes/contention.rs"]
mod contention;
#[path = "scheduler_processes/history.rs"]
mod history;
#[path = "scheduler_processes/leadership.rs"]
mod leadership;
#[path = "scheduler_processes/membership.rs"]
mod membership;
#[path = "scheduler_processes/recovery.rs"]
mod recovery;
#[path = "scheduler_processes/rollback.rs"]
mod rollback;
#[path = "scheduler_processes/scale_in.rs"]
mod scale_in;

use std::{
    process::{Command, Stdio},
    time::Duration,
};

use common::{API_KEY, Process};
use sqlx::{PgPool, types::Uuid};

#[test]
fn cli_help_does_not_require_a_database() {
    let output = Command::new(env!("CARGO_BIN_EXE_cronferry"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("migrate"));
}

#[test]
fn invalid_executor_configuration_fails_at_startup() {
    let output = Command::new(env!("CARGO_BIN_EXE_cronferry"))
        .env(
            "DATABASE_URL",
            "postgresql://cronferry:cronferry@127.0.0.1/cronferry",
        )
        .env("API_KEY", API_KEY)
        .env("EXECUTOR_MAX_CONCURRENCY", "0")
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("EXECUTOR_MAX_CONCURRENCY"));
}

#[sqlx::test(migrations = "./migrations")]
async fn wildcard_private_hosts_emit_a_startup_warning(pool: PgPool) {
    use std::io::{BufRead, BufReader};

    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{database}"));

    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_cronferry"))
            .env("DATABASE_URL", url.as_str())
            .env("HTTP_HOST", "127.0.0.1")
            .env("HTTP_PORT", "0")
            .env("API_KEY", API_KEY)
            .env("CRON_ALLOWED_PRIVATE_HOSTS", "*")
            .env("RUST_LOG", "cronferry=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );

    let stdout = process.0.stdout.take().unwrap();
    let logged = tokio::task::spawn_blocking(move || {
        let mut warned = false;
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("CRON_ALLOWED_PRIVATE_HOSTS=*") && line.contains("WARN") {
                warned = true;
            }
            if line.contains("CronFerry API listening") {
                return warned;
            }
        }
        false
    });

    let warned = tokio::time::timeout(Duration::from_secs(10), logged)
        .await
        .unwrap()
        .unwrap();
    assert!(warned, "wildcard mode must warn before the API starts");
}

#[sqlx::test(migrations = "./migrations")]
async fn migration_command_runs_without_starting_the_api(pool: PgPool) {
    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{database}"));
    let output = Command::new(env!("CARGO_BIN_EXE_cronferry"))
        .arg("migrate")
        .env("DATABASE_URL", url.as_str())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "migration command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("migrations applied"));
}

#[sqlx::test(migrations = "./migrations")]
async fn invalid_otel_exporter_does_not_prevent_api_startup(pool: PgPool) {
    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{database}"));
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut process = Command::new(env!("CARGO_BIN_EXE_cronferry"))
        .env("DATABASE_URL", url.as_str())
        .env("HTTP_HOST", "127.0.0.1")
        .env("HTTP_PORT", port.to_string())
        .env("API_KEY", API_KEY)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "not-a-valid-endpoint")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/health/live");
    let ready = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = client.get(&url).send().await
                && response.status().is_success()
            {
                break;
            }
            assert!(
                process.try_wait().unwrap().is_none(),
                "API exited during startup"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let _ = process.kill();
    let _ = process.wait();
    ready.expect("API did not start when the OTLP exporter configuration was invalid");
}

#[sqlx::test(migrations = "./migrations")]
async fn unavailable_otel_collector_does_not_stop_api_requests(pool: PgPool) {
    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{database}"));
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut process = Command::new(env!("CARGO_BIN_EXE_cronferry"))
        .env("DATABASE_URL", url.as_str())
        .env("HTTP_HOST", "127.0.0.1")
        .env("HTTP_PORT", port.to_string())
        .env("API_KEY", API_KEY)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
        .env("OTEL_EXPORTER_OTLP_TIMEOUT", "100")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let client = reqwest::Client::new();
    let health_url = format!("http://127.0.0.1:{port}/health/live");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if client
                .get(&health_url)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            assert!(
                process.try_wait().unwrap().is_none(),
                "API exited during startup"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("API did not start with an unavailable collector");
    tokio::time::sleep(Duration::from_secs(6)).await;
    let still_serving = client
        .get(health_url)
        .send()
        .await
        .is_ok_and(|response| response.status().is_success());
    let _ = process.kill();
    let _ = process.wait();
    assert!(still_serving, "API stopped after OTLP export failed");
}

#[sqlx::test(migrations = "./migrations")]
async fn sigterm_bounds_api_drain_when_a_request_is_blocked(pool: PgPool) {
    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut database_url = reqwest::Url::parse(&base).unwrap();
    database_url.set_path(&format!("/{database}"));
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut process = spawn_instance_with_drain_timeout(database_url.as_str(), port, 1);
    let client = reqwest::Client::new();
    let health_url = format!("http://127.0.0.1:{port}/health/live");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if client.get(&health_url).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("API did not start");

    let job_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO jobs(id,name,schedule,timezone,url)
         VALUES($1,'shutdown-test','* * * * *','UTC','https://example.com')",
    )
    .bind(job_id)
    .execute(&pool)
    .await
    .unwrap();
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM jobs WHERE id=$1 FOR UPDATE")
        .bind(job_id)
        .fetch_one(&mut *lock)
        .await
        .unwrap();

    let delete_url = format!("http://127.0.0.1:{port}/v1/jobs/{job_id}");
    let request = tokio::spawn(async move {
        client
            .delete(delete_url)
            .header("x-api-key", API_KEY)
            .send()
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'
                       AND state = 'active'
                 )",
            )
            .fetch_one(&pool)
            .await
            .unwrap();

            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("API request did not block behind the test row lock");

    let pid = process.0.id().to_string();
    let signal = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(
        signal.success(),
        "failed to send SIGTERM to the API process"
    );
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    let status = match status {
        Ok(status) => status,
        Err(_) => {
            use std::io::Read;

            process.0.kill().unwrap();
            process.0.wait().unwrap();
            let mut logs = String::new();
            if let Some(mut stdout) = process.0.stdout.take() {
                stdout.read_to_string(&mut logs).unwrap();
            }
            panic!("API process exceeded its bounded graceful shutdown: {logs}");
        }
    };
    assert!(status.success(), "API did not exit cleanly after SIGTERM");
    drop(lock);
    let _ = request.await;
}

fn spawn_instance_with_drain_timeout(database_url: &str, port: u16, timeout: u64) -> Process {
    Process(
        Command::new(env!("CARGO_BIN_EXE_cronferry"))
            .env("DATABASE_URL", database_url)
            .env("HTTP_HOST", "127.0.0.1")
            .env("HTTP_PORT", port.to_string())
            .env("HTTP_DRAIN_TIMEOUT_SECONDS", timeout.to_string())
            .env("API_KEY", API_KEY)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

#[sqlx::test(migrations = "./migrations")]
async fn drain_timeout_does_not_stop_a_running_api(pool: PgPool) {
    let database: String = common::current_database(&pool).await;
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL required by SQLx tests");
    let mut database_url = reqwest::Url::parse(&base).unwrap();
    database_url.set_path(&format!("/{database}"));
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let mut process = spawn_instance_with_drain_timeout(database_url.as_str(), port, 1);
    let client = reqwest::Client::new();
    let health_url = format!("http://127.0.0.1:{port}/health/live");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if client.get(&health_url).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("API did not start");

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        process.0.try_wait().unwrap().is_none(),
        "API exited when the drain timeout elapsed without a shutdown signal"
    );
}
