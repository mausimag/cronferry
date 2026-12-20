use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, Uri},
};
use chrono::{DateTime, Datelike, Timelike, Utc};
use sqlx::{PgPool, types::Uuid};

pub const API_KEY: &str = "integration-test-key-at-least-32-characters";

static LOG_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub fn database_url_for(base: &str, database: &str) -> String {
    let mut url = reqwest::Url::parse(base).unwrap();
    url.set_path(&format!("/{database}"));
    url.to_string()
}

pub async fn current_database(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT current_database()")
        .fetch_one(pool)
        .await
        .unwrap()
}

pub struct Process(pub Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub struct LoggedProcess {
    pub(crate) child: Child,
    pub(crate) logs: Arc<Mutex<Vec<String>>>,
    readers: Vec<std::thread::JoinHandle<()>>,
}

impl LoggedProcess {
    pub fn spawn(database_url: &str, label: &str, envs: &[(&str, &str)]) -> Self {
        let sequence = LOG_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let log_dir = std::env::temp_dir().join("cronferry-process-logs");
        Self::spawn_in(database_url, &format!("{label}-{sequence}"), &log_dir, envs)
    }

    pub fn spawn_in(
        database_url: &str,
        label: &str,
        log_dir: &Path,
        envs: &[(&str, &str)],
    ) -> Self {
        fs::create_dir_all(log_dir).unwrap();
        let stdout_file = File::create(log_dir.join(format!("{label}.out.log"))).unwrap();
        let stderr_file = File::create(log_dir.join(format!("{label}.err.log"))).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_cronferry"));
        command
            .env("DATABASE_URL", database_url)
            .env("HTTP_HOST", "127.0.0.1")
            .env("HTTP_PORT", "0")
            .env("API_KEY", API_KEY)
            .env("RUST_LOG", "cronferry=info");

        for (name, value) in envs {
            command.env(name, value);
        }

        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let logs = Arc::new(Mutex::new(Vec::new()));
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let stdout_logs = logs.clone();
        let stdout_reader = std::thread::spawn(move || {
            let mut writer = std::io::BufWriter::new(stdout_file);

            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = writeln!(writer, "{line}");
                let _ = writer.flush();
                stdout_logs.lock().unwrap().push(line);
            }
        });

        let stderr_logs = logs.clone();
        let stderr_reader = std::thread::spawn(move || {
            let mut writer = std::io::BufWriter::new(stderr_file);

            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let _ = writeln!(writer, "{line}");
                let _ = writer.flush();
                stderr_logs.lock().unwrap().push(line);
            }
        });

        Self {
            child,
            logs,
            readers: vec![stdout_reader, stderr_reader],
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();

        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl Drop for LoggedProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

pub trait TestProcess {
    fn child(&self) -> &Child;
    fn child_mut(&mut self) -> &mut Child;
}

impl TestProcess for Process {
    fn child(&self) -> &Child {
        &self.0
    }

    fn child_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl TestProcess for LoggedProcess {
    fn child(&self) -> &Child {
        &self.child
    }

    fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }
}

pub fn send_signal<P: TestProcess>(process: &P, signal: &str) {
    let pid = process.child().id().to_string();
    let status = Command::new("kill").args([signal, &pid]).status().unwrap();
    assert!(status.success(), "failed to send {signal}");
}

pub fn send_sigterm<P: TestProcess>(process: &P) {
    send_signal(process, "-TERM");
}

pub fn send_sigstop<P: TestProcess>(process: &P) {
    send_signal(process, "-STOP");
}

pub fn send_sigcont<P: TestProcess>(process: &P) {
    send_signal(process, "-CONT");
}

pub async fn wait_for_process_exit<P: TestProcess>(
    process: &mut P,
    timeout: Duration,
) -> ExitStatus {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(status) = process.child_mut().try_wait().unwrap() {
            return status;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "process did not exit within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub fn parsed_logs(process: &LoggedProcess) -> Vec<serde_json::Value> {
    process
        .logs
        .lock()
        .unwrap()
        .iter()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .collect()
}

pub fn log_message(value: &serde_json::Value) -> &str {
    value["fields"]["message"].as_str().unwrap_or_default()
}

pub fn log_field_str<'a>(value: &'a serde_json::Value, name: &str) -> Option<&'a str> {
    value["fields"][name].as_str()
}

pub fn log_field_u64(value: &serde_json::Value, name: &str) -> Option<u64> {
    value["fields"][name].as_u64().or_else(|| {
        value["fields"][name]
            .as_str()
            .and_then(|raw| raw.parse().ok())
    })
}

pub fn log_node_id(value: &serde_json::Value) -> Option<Uuid> {
    log_field_str(value, "node_id").and_then(|raw| Uuid::parse_str(raw).ok())
}

pub fn spawn_replica(database_url: &str, label: &str, envs: &[(&str, &str)]) -> LoggedProcess {
    let mut merged = vec![
        ("CRON_ALLOWED_PRIVATE_HOSTS", "localhost"),
        ("EXECUTOR_POLL_INTERVAL_MS", "50"),
    ];
    merged.extend_from_slice(envs);
    LoggedProcess::spawn(database_url, label, &merged)
}

pub async fn wait_for_log(
    process: &LoggedProcess,
    message: &str,
    timeout: Duration,
) -> serde_json::Value {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(value) = parsed_logs(process)
            .into_iter()
            .find(|value| log_message(value) == message)
        {
            return value;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "log message {message:?} did not appear within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn wait_for_log_containing(
    process: &LoggedProcess,
    needle: &str,
    timeout: Duration,
) -> serde_json::Value {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(value) = parsed_logs(process).into_iter().find(|value| {
            log_message(value).contains(needle)
                || value
                    .get("fields")
                    .is_some_and(|fields| fields.to_string().contains(needle))
        }) {
            return value;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "log containing {needle:?} did not appear within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn wait_for_api_base(process: &LoggedProcess, timeout: Duration) -> String {
    let event = wait_for_log(process, "CronFerry API listening", timeout).await;
    let address = log_field_str(&event, "address").expect("API listening log has address");
    format!("http://{address}")
}

pub async fn wait_for_registered_node(process: &LoggedProcess, timeout: Duration) -> Uuid {
    let event = wait_for_log(process, "Scheduler node registered", timeout).await;
    log_node_id(&event).expect("registration log has node_id")
}

pub async fn live_nodes(pool: &PgPool) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT id FROM scheduler_nodes WHERE lease_until > now() ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

pub async fn live_node_roles(pool: &PgPool) -> Vec<(Uuid, String)> {
    sqlx::query_as(
        "SELECT node.id,
                CASE
                    WHEN leader.node_id = node.id AND leader.lease_until > now() THEN 'master'
                    ELSE 'worker'
                END AS role
         FROM scheduler_nodes AS node
         LEFT JOIN scheduler_leader AS leader ON leader.id = 1
         WHERE node.lease_until > now()
         ORDER BY node.id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

pub struct LeaderRecord {
    pub node_id: Uuid,
    pub epoch: i64,
    pub promoted_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
}

pub async fn valid_leader(pool: &PgPool) -> Option<LeaderRecord> {
    let row: (Option<Uuid>, i64, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "SELECT node_id, epoch, promoted_at, lease_until
         FROM scheduler_leader
         WHERE id = 1 AND lease_until > clock_timestamp()",
    )
    .fetch_optional(pool)
    .await
    .unwrap()?;

    Some(LeaderRecord {
        node_id: row.0?,
        epoch: row.1,
        promoted_at: row.2,
        lease_until: row.3,
    })
}

pub async fn wait_for_leader(pool: &PgPool, timeout: Duration) -> LeaderRecord {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(leader) = valid_leader(pool).await {
            return leader;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no valid scheduler leader within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn wait_for_leader_epoch(
    pool: &PgPool,
    previous_epoch: i64,
    timeout: Duration,
) -> LeaderRecord {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(leader) = valid_leader(pool).await
            && leader.epoch > previous_epoch
        {
            return leader;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "leader epoch did not advance beyond {previous_epoch} within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn insert_job(pool: &PgPool, name: &str, schedule: &str, url: &str) -> Uuid {
    insert_job_with(pool, name, schedule, url, 30, 1, 0).await
}

pub async fn insert_job_with(
    pool: &PgPool,
    name: &str,
    schedule: &str,
    url: &str,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
) -> Uuid {
    let id = Uuid::now_v7();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO jobs (
             id, name, schedule, timezone, url,
             timeout_seconds, max_attempts, retry_backoff_seconds
         ) VALUES ($1, $2, $3, 'UTC', $4, $5, $6, $7)",
    )
    .bind(id)
    .bind(name)
    .bind(schedule)
    .bind(url)
    .bind(timeout_seconds)
    .bind(max_attempts)
    .bind(retry_backoff_seconds)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("UPDATE scheduler_state SET version = version + 1 WHERE id = 1")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

pub fn cron_at(at: DateTime<Utc>) -> String {
    format!(
        "{} {} {} {} {} *",
        at.second(),
        at.minute(),
        at.hour(),
        at.day(),
        at.month()
    )
}

pub fn whole_second(at: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp(at.timestamp(), 0).unwrap()
}

pub fn next_whole_second_after(at: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp(at.timestamp() + 1, 0).unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Observation {
    pub key: Uuid,
    pub path: String,
}

#[derive(Clone)]
struct SinkState {
    observations: Arc<Mutex<Vec<Observation>>>,
}

pub struct ObservationSink {
    pub base_url: String,
    observations: Arc<Mutex<Vec<Observation>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ObservationSink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl ObservationSink {
    pub async fn start() -> Self {
        let observations = Arc::new(Mutex::new(Vec::new()));
        let state = SinkState {
            observations: observations.clone(),
        };
        let app = Router::new().fallback(record_observation).with_state(state);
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

    pub fn observations(&self) -> Vec<Observation> {
        self.observations.lock().unwrap().clone()
    }

    pub async fn wait_for_count(&self, expected: usize, timeout: Duration) -> Vec<Observation> {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let observations = self.observations();
            if observations.len() == expected {
                return observations;
            }
            assert!(
                observations.len() < expected,
                "unexpected extra observations: {observations:?}"
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected {expected} observations, saw {observations:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub async fn wait_for_at_least(&self, expected: usize, timeout: Duration) -> Vec<Observation> {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let observations = self.observations();
            if observations.len() >= expected {
                return observations;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected at least {expected} observations, saw {observations:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

async fn record_observation(
    State(state): State<SinkState>,
    headers: HeaderMap,
    uri: Uri,
) -> StatusCode {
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
    StatusCode::OK
}

pub async fn response_json(response: reqwest::Response) -> serde_json::Value {
    let bytes = response.bytes().await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
