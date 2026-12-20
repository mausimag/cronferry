pub mod cron;
pub mod leadership;

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row, types::Uuid};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
};
use tracing::{debug, error, info, warn};

use crate::db::membership::Leadership;

pub(crate) type SchedulerError = Box<dyn std::error::Error + Send + Sync>;

const SCHEDULE_GRACE: chrono::Duration = chrono::Duration::seconds(10);
const MATERIALIZATION_BACKOFF: Duration = Duration::from_secs(5);
const MATERIALIZATION_BACKOFF_CHRONO: chrono::Duration = chrono::Duration::seconds(5);
const CONFIG_POLL_INTERVAL: Duration = Duration::from_secs(5);
const MATERIALIZATION_CONCURRENCY_LIMIT: usize = 4;
const MATERIALIZATION_LOCK_TIMEOUT: Duration = Duration::from_millis(250);
const MATERIALIZATION_STATEMENT_TIMEOUT: Duration = Duration::from_secs(1);
const SNAPSHOT_LOAD_TIMEOUT: Duration = Duration::from_secs(30);
const VERSION_POLL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Control {
    Active,
    Paused,
    Stop,
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct DueJob {
    wake_at: DateTime<Utc>,
    at: DateTime<Utc>,
    id: Uuid,
    version: i64,
}

#[derive(Clone)]
struct ScheduledJob {
    schedule: cron::Schedule,
    timezone: jiff::tz::TimeZone,
    request_config: Value,
    due: DueJob,
}

struct Snapshot {
    version: i64,
    jobs: HashMap<Uuid, ScheduledJob>,
    heap: BinaryHeap<Reverse<DueJob>>,
}

impl Snapshot {
    fn advance_job(&mut self, id: Uuid, next: DateTime<Utc>) {
        if let Some(job) = self.jobs.get_mut(&id) {
            job.due.at = next;
            job.due.wake_at = next;
            self.heap.push(Reverse(job.due.clone()));
        }
    }

    fn defer_job(&mut self, id: Uuid, wake_at: DateTime<Utc>) {
        if let Some(job) = self.jobs.get_mut(&id) {
            job.due.wake_at = wake_at;
            self.heap.push(Reverse(job.due.clone()));
        }
    }

    fn requeue_due(&mut self, id: Uuid) {
        if let Some(job) = self.jobs.get(&id) {
            self.heap.push(Reverse(job.due.clone()));
        }
    }
}

struct SnapshotRow {
    id: Uuid,
    version: i64,
    schedule: String,
    timezone: String,
    updated_at: DateTime<Utc>,
    request_config: Value,
}

impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for SnapshotRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.try_get("id")?,
            version: row.try_get("version")?,
            schedule: row.try_get("schedule")?,
            timezone: row.try_get("timezone")?,
            updated_at: row.try_get("updated_at")?,
            request_config: row.try_get("request_config")?,
        })
    }
}

fn build_snapshot(
    version: i64,
    promoted_at: DateTime<Utc>,
    rows: Vec<SnapshotRow>,
    previous: Option<&Snapshot>,
) -> Snapshot {
    let mut jobs = HashMap::with_capacity(rows.len());

    for row in rows {
        let previous_job = previous
            .and_then(|snapshot| snapshot.jobs.get(&row.id))
            .filter(|job| job.due.version == row.version);

        let (schedule, timezone) = if let Some(job) = previous_job {
            (job.schedule.clone(), job.timezone.clone())
        } else {
            let schedule = match cron::parse(&row.schedule, row.id) {
                Ok(schedule) => schedule,
                Err(error) => {
                    warn!(
                        job_id = %row.id,
                        %error,
                        "Skipping job with invalid cron expression"
                    );
                    continue;
                }
            };
            let timezone = match jiff::tz::TimeZone::get(&row.timezone) {
                Ok(timezone) => timezone,
                Err(error) => {
                    warn!(
                        job_id = %row.id,
                        %error,
                        "Skipping job with unknown timezone"
                    );
                    continue;
                }
            };

            (schedule, timezone)
        };

        let (at, wake_at) = match previous_job {
            Some(job) => (job.due.at, job.due.wake_at),
            None => {
                let cutoff = promoted_at.max(row.updated_at);
                let at = match cron::next_occurrence(schedule.cron(), &timezone, cutoff) {
                    Ok(at) => at,
                    Err(error) => {
                        warn!(
                            job_id = %row.id,
                            %error,
                            "Skipping job with unschedulable cron expression"
                        );
                        continue;
                    }
                };

                (at, at)
            }
        };

        jobs.insert(
            row.id,
            ScheduledJob {
                schedule,
                timezone,
                request_config: row.request_config,
                due: DueJob {
                    wake_at,
                    at,
                    id: row.id,
                    version: row.version,
                },
            },
        );
    }

    let heap = jobs.values().map(|job| Reverse(job.due.clone())).collect();

    Snapshot {
        version,
        jobs,
        heap,
    }
}

async fn load_snapshot(
    pool: &PgPool,
    grant: Leadership,
    previous: Option<&Snapshot>,
) -> Result<Snapshot, SchedulerError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;

    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id = 1")
        .fetch_one(&mut *tx)
        .await?;
    let rows = sqlx::query_as::<_, SnapshotRow>(
        "SELECT id,
                version,
                schedule,
                timezone,
                updated_at,
                jsonb_build_object(
                    'url', url,
                    'method', method,
                    'headers', headers,
                    'query_params', query_params,
                    'body', body,
                    'timeout_seconds', timeout_seconds,
                    'max_attempts', max_attempts,
                    'retry_backoff_seconds', retry_backoff_seconds
                ) AS request_config
         FROM jobs
         WHERE enabled AND deleted_at IS NULL",
    )
    .fetch_all(&mut *tx)
    .await?;

    let snapshot = build_snapshot(version, grant.promoted_at, rows, previous);
    tx.commit().await?;
    Ok(snapshot)
}

enum MaterializeOutcome {
    Inserted { next: DateTime<Utc> },
    Duplicate { next: DateTime<Utc> },
    Skipped { next: DateTime<Utc> },
    Stale,
    NotYet,
}

#[derive(Debug)]
enum MaterializeError {
    Database(sqlx::Error),
    GrantLost,
    Schedule(cron::ScheduleError),
    TaskFailure(String),
}

impl From<sqlx::Error> for MaterializeError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl std::fmt::Display for MaterializeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "{error}"),
            Self::GrantLost => formatter.write_str("leadership grant is no longer valid"),
            Self::Schedule(error) => write!(formatter, "{error}"),
            Self::TaskFailure(error) => formatter.write_str(error),
        }
    }
}

fn lock_contention(error: &MaterializeError) -> bool {
    match error {
        MaterializeError::Database(sqlx::Error::Database(error)) => {
            error.code().is_some_and(|code| code.as_ref() == "55P03")
        }
        _ => false,
    }
}

fn database_unavailable(error: &MaterializeError) -> bool {
    match error {
        MaterializeError::Database(error) => database_error_unavailable(error),
        _ => false,
    }
}

fn database_error_unavailable(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed => true,
        sqlx::Error::Database(error) => error.code().is_some_and(|code| {
            // Connection failures, resource exhaustion, shutdown and read-only failover.
            code.starts_with("08")
                || code.starts_with("53")
                || matches!(
                    code.as_ref(),
                    "25P03" | "57P01" | "57P02" | "57P03" | "25006" | "55006"
                )
        }),
        _ => false,
    }
}

fn materialization_concurrency(pool: &PgPool) -> usize {
    let max_connections = usize::try_from(pool.options().get_max_connections()).unwrap_or(1);
    max_connections
        .saturating_sub(2)
        .clamp(1, MATERIALIZATION_CONCURRENCY_LIMIT)
}

fn take_due_jobs(snapshot: &mut Snapshot, limit: usize) -> Vec<ScheduledJob> {
    let now = Utc::now();
    let mut jobs = Vec::new();

    while jobs.len() < limit {
        let Some(Reverse(due)) = snapshot.heap.peek() else {
            break;
        };
        if due.wake_at > now {
            break;
        }

        let Reverse(due) = snapshot.heap.pop().expect("due occurrence exists");
        crate::metrics::scheduler_delay((now - due.at).num_milliseconds() as f64 / 1000.0);

        if let Some(job) = snapshot.jobs.get(&due.id) {
            jobs.push(job.clone());
        }
    }

    jobs
}

fn recover_popped(snapshot: &mut Snapshot, popped_ids: &[Uuid]) {
    for id in popped_ids {
        snapshot.requeue_due(*id);
    }
}

async fn materialize(
    pool: &PgPool,
    grant: Leadership,
    job: &ScheduledJob,
) -> Result<MaterializeOutcome, MaterializeError> {
    let mut tx = crate::db::begin_bounded(
        pool,
        MATERIALIZATION_STATEMENT_TIMEOUT,
        MATERIALIZATION_LOCK_TIMEOUT,
    )
    .await?;

    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR SHARE")
        .execute(&mut *tx)
        .await?;

    let leader = sqlx::query(
        "WITH clock AS (SELECT clock_timestamp() AS now)
         SELECT node_id,
                epoch,
                lease_until > clock.now AS valid,
                clock.now AS now
         FROM scheduler_leader
         CROSS JOIN clock
         WHERE id = 1",
    )
    .fetch_one(&mut *tx)
    .await?;
    let node_id: Option<Uuid> = leader.try_get("node_id")?;
    let epoch: i64 = leader.try_get("epoch")?;
    let valid: bool = leader.try_get("valid")?;

    if node_id != Some(grant.node_id) || epoch != grant.epoch || !valid {
        let _ = tx.rollback().await;
        return Err(MaterializeError::GrantLost);
    }

    let job_row = sqlx::query(
        "SELECT version, enabled, deleted_at
         FROM jobs
         WHERE id = $1
         FOR NO KEY UPDATE",
    )
    .bind(job.due.id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(job_row) = job_row else {
        tx.rollback().await?;
        return Ok(MaterializeOutcome::Stale);
    };
    let version: i64 = job_row.try_get("version")?;
    let enabled: bool = job_row.try_get("enabled")?;
    let deleted: Option<DateTime<Utc>> = job_row.try_get("deleted_at")?;

    if version != job.due.version || !enabled || deleted.is_some() {
        tx.rollback().await?;
        return Ok(MaterializeOutcome::Stale);
    }

    let leader = sqlx::query(
        "WITH clock AS (SELECT clock_timestamp() AS now)
         SELECT node_id,
                epoch,
                lease_until > clock.now AS valid,
                clock.now AS now
         FROM scheduler_leader
         CROSS JOIN clock
         WHERE id = 1",
    )
    .fetch_one(&mut *tx)
    .await?;
    let current_node: Option<Uuid> = leader.try_get("node_id")?;
    let current_epoch: i64 = leader.try_get("epoch")?;
    let valid: bool = leader.try_get("valid")?;
    let now: DateTime<Utc> = leader.try_get("now")?;

    if current_node != Some(grant.node_id) || current_epoch != grant.epoch || !valid {
        let _ = tx.rollback().await;
        return Err(MaterializeError::GrantLost);
    }

    if now < job.due.at {
        tx.rollback().await?;
        return Ok(MaterializeOutcome::NotYet);
    }

    let missed = now - job.due.at > SCHEDULE_GRACE;
    // Anchor the next occurrence at database now so a delayed batch cannot loop
    // through every elapsed second-level boundary.
    let next = cron::next_occurrence(job.schedule.cron(), &job.timezone, now)
        .map_err(MaterializeError::Schedule)?;

    if missed {
        tx.commit().await?;
        return Ok(MaterializeOutcome::Skipped { next });
    }

    let inserted = sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, next_attempt_at,
             request_config, trigger_kind
         ) VALUES ($1, $2, $3, $4, 'pending', $4, $5, 'scheduled')
         ON CONFLICT (job_id, scheduled_at) WHERE trigger_kind = 'scheduled' DO NOTHING
         RETURNING id",
    )
    .bind(Uuid::now_v7())
    .bind(job.due.id)
    .bind(job.due.version)
    .bind(job.due.at)
    .bind(&job.request_config)
    .fetch_optional(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(if inserted.is_some() {
        MaterializeOutcome::Inserted { next }
    } else {
        MaterializeOutcome::Duplicate { next }
    })
}

enum BatchResult {
    Completed(Vec<(Uuid, Result<MaterializeOutcome, MaterializeError>)>),
    Interrupted(Control),
}

async fn run_batch(
    pool: &PgPool,
    grant: Leadership,
    jobs: Vec<ScheduledJob>,
    limit: usize,
    control: &mut watch::Receiver<Control>,
) -> BatchResult {
    let mut tasks = JoinSet::new();
    let mut remaining = jobs.into_iter();
    let mut results = Vec::new();
    let expected = remaining.len();

    loop {
        while tasks.len() < limit {
            let Some(job) = remaining.next() else {
                break;
            };
            let id = job.due.id;
            let pool = pool.clone();
            tasks.spawn(async move { (id, materialize(&pool, grant, &job).await) });
        }

        if results.len() == expected {
            return BatchResult::Completed(results);
        }

        tokio::select! {
            changed = control.changed() => {
                let mode = match changed {
                    Ok(()) => *control.borrow_and_update(),
                    Err(_) => Control::Stop,
                };

                if mode != Control::Active {
                    tasks.abort_all();
                    while tasks.join_next().await.is_some() {}
                    return BatchResult::Interrupted(mode);
                }
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Some(Ok(result)) => results.push(result),
                    Some(Err(error)) => results.push((
                        Uuid::nil(),
                        Err(MaterializeError::TaskFailure(error.to_string())),
                    )),
                    None => {}
                }
            }
        }
    }
}

async fn wait_until_active(control: &mut watch::Receiver<Control>) -> bool {
    loop {
        let mode = { *control.borrow_and_update() };
        match mode {
            Control::Active => return true,
            Control::Stop => return false,
            Control::Paused => {
                if control.changed().await.is_err() {
                    return false;
                }
            }
        }
    }
}

async fn changed_control(control: &mut watch::Receiver<Control>) -> Control {
    match control.changed().await {
        Ok(()) => *control.borrow_and_update(),
        Err(_) => Control::Stop,
    }
}

async fn wait_after_reconcile(control: &mut watch::Receiver<Control>) -> bool {
    match changed_control(control).await {
        Control::Active => true,
        Control::Stop => false,
        Control::Paused => wait_until_active(control).await,
    }
}

pub(crate) async fn run_master(
    pool: PgPool,
    grant: Leadership,
    mut control: watch::Receiver<Control>,
    reconcile: Arc<Notify>,
) {
    let mut snapshot: Option<Snapshot> = None;
    let mut next_load_at: Option<Instant> = Some(Instant::now());
    let mut reload_reason = "startup";
    let mut materialization_paused_until = Instant::now();
    let mut poll = tokio::time::interval(CONFIG_POLL_INTERVAL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    poll.tick().await;

    loop {
        if !wait_until_active(&mut control).await {
            return;
        }

        let load_due = match snapshot {
            None => next_load_at.is_none_or(|at| Instant::now() >= at),
            Some(_) => next_load_at.is_some_and(|at| Instant::now() >= at),
        };

        if load_due {
            let reason = if snapshot.is_none() {
                "startup"
            } else {
                reload_reason
            };
            let started = Instant::now();
            let loaded = {
                let previous = snapshot.as_ref();
                let load = tokio::time::timeout(
                    SNAPSHOT_LOAD_TIMEOUT,
                    load_snapshot(&pool, grant, previous),
                );
                tokio::pin!(load);

                loop {
                    tokio::select! {
                        mode = changed_control(&mut control) => {
                            if mode != Control::Active {
                                break None;
                            }
                        }
                        result = &mut load => break Some(result),
                    }
                }
            };

            let Some(loaded) = loaded else {
                continue;
            };

            match loaded {
                Ok(Ok(loaded)) => {
                    crate::metrics::cache_reload(true);
                    info!(
                        version = loaded.version,
                        jobs = loaded.jobs.len(),
                        reason,
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0,
                        "Schedule snapshot loaded"
                    );
                    snapshot = Some(loaded);
                    next_load_at = None;
                }
                Ok(Err(error)) => {
                    crate::metrics::cache_reload(false);
                    error!(
                        %error,
                        reason,
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0,
                        "Schedule snapshot load failed"
                    );
                    next_load_at = Some(Instant::now() + MATERIALIZATION_BACKOFF);
                }
                Err(_) => {
                    crate::metrics::cache_reload(false);
                    error!(
                        reason,
                        timeout_ms = SNAPSHOT_LOAD_TIMEOUT.as_millis(),
                        "Schedule snapshot load timed out"
                    );
                    next_load_at = Some(Instant::now() + MATERIALIZATION_BACKOFF);
                }
            }

            continue;
        }

        let mut delay = CONFIG_POLL_INTERVAL;
        if let Some(snapshot) = snapshot.as_ref()
            && let Some(Reverse(due)) = snapshot.heap.peek()
        {
            delay = delay.min(
                (due.wake_at - Utc::now())
                    .to_std()
                    .unwrap_or(Duration::ZERO),
            );
        }
        if let Some(next_load_at) = next_load_at {
            delay = delay.min(next_load_at.saturating_duration_since(Instant::now()));
        }
        let paused_remaining =
            materialization_paused_until.saturating_duration_since(Instant::now());
        if !paused_remaining.is_zero() {
            delay = delay.min(paused_remaining);
        }

        tokio::select! {
            mode = changed_control(&mut control) => {
                if mode != Control::Active {
                    continue;
                }
            }
            _ = poll.tick() => {
                let polled = tokio::time::timeout(
                    VERSION_POLL_TIMEOUT,
                    crate::db::scheduler_version(&pool),
                );
                tokio::pin!(polled);
                let result = loop {
                    tokio::select! {
                        mode = changed_control(&mut control) => {
                            if mode != Control::Active {
                                break None;
                            }
                        }
                        result = &mut polled => break Some(result),
                    }
                };
                let Some(result) = result else {
                    continue;
                };

                match result {
                    Ok(Ok(version)) => {
                        if let Some(snapshot) = snapshot.as_ref() {
                            if snapshot.version != version {
                                next_load_at = Some(Instant::now());
                                reload_reason = "version_change";
                            }
                        } else {
                            next_load_at = Some(Instant::now());
                        }
                    }
                    Ok(Err(error)) => {
                        error!(%error, "Schedule version poll failed");
                        if database_error_unavailable(&error) {
                            materialization_paused_until =
                                Instant::now() + MATERIALIZATION_BACKOFF;
                        }
                    }
                    Err(_) => error!(
                        timeout_ms = VERSION_POLL_TIMEOUT.as_millis(),
                        "Schedule version poll timed out"
                    ),
                }
            }
            _ = tokio::time::sleep(delay) => {
                if Instant::now() < materialization_paused_until {
                    continue;
                }
                let Some(state) = snapshot.as_mut() else {
                    continue;
                };
                let limit = materialization_concurrency(&pool);
                let jobs = take_due_jobs(state, limit);
                if jobs.is_empty() {
                    continue;
                }
                let popped_ids: Vec<Uuid> = jobs.iter().map(|job| job.due.id).collect();

                match run_batch(&pool, grant, jobs, limit, &mut control).await {
                    BatchResult::Interrupted(mode) => {
                        recover_popped(state, &popped_ids);
                        if mode == Control::Stop {
                            return;
                        }
                        continue;
                    }
                    BatchResult::Completed(results) => {
                        let mut grant_lost = false;

                        for (id, result) in results {
                            let due = state.jobs.get(&id).map(|job| job.due.clone());

                            match result {
                                Ok(MaterializeOutcome::Inserted { next }) => {
                                    state.advance_job(id, next);
                                }
                                Ok(MaterializeOutcome::Duplicate { next }) => {
                                    debug!(job_id = %id, next = %next, "Scheduled occurrence already materialized");
                                    state.advance_job(id, next);
                                }
                                Ok(MaterializeOutcome::Skipped { next }) => {
                                    if let Some(due) = &due {
                                        info!(
                                            job_id = %due.id,
                                            scheduled_at = %due.at,
                                            next = %next,
                                            "Missed occurrence skipped"
                                        );
                                    }
                                    state.advance_job(id, next);
                                }
                                Ok(MaterializeOutcome::Stale) => {
                                    if let Some(due) = &due {
                                        warn!(
                                            job_id = %due.id,
                                            version = due.version,
                                            "Scheduled job changed or disappeared; reloading snapshot"
                                        );
                                    }
                                    next_load_at = Some(Instant::now());
                                    reload_reason = "stale_job";
                                }
                                Ok(MaterializeOutcome::NotYet) => {
                                    state.defer_job(
                                        id,
                                        Utc::now() + chrono::Duration::milliseconds(100),
                                    );
                                }
                                Err(error) => {
                                    if matches!(error, MaterializeError::GrantLost) {
                                        grant_lost = true;
                                    }

                                    if let Some(due) = &due {
                                        if lock_contention(&error) {
                                            warn!(
                                                job_id = %due.id,
                                                scheduled_at = %due.at,
                                                retry_after_ms = MATERIALIZATION_BACKOFF.as_millis(),
                                                %error,
                                                "Job row locked; deferring occurrence"
                                            );
                                        } else {
                                            error!(
                                                job_id = %due.id,
                                                scheduled_at = %due.at,
                                                %error,
                                                "Occurrence materialization failed"
                                            );
                                        }
                                    } else {
                                        error!(%error, "Occurrence materialization task failed");
                                    }

                                    if id.is_nil() {
                                        next_load_at = Some(Instant::now());
                                        reload_reason = "task_failure";
                                    } else if matches!(error, MaterializeError::GrantLost) {
                                        state.requeue_due(id);
                                    } else {
                                        state.defer_job(
                                            id,
                                            Utc::now() + MATERIALIZATION_BACKOFF_CHRONO,
                                        );
                                    }

                                    if database_unavailable(&error) {
                                        materialization_paused_until =
                                            Instant::now() + MATERIALIZATION_BACKOFF;
                                    }
                                }
                            }
                        }

                        if grant_lost {
                            reconcile.notify_one();
                            if !wait_after_reconcile(&mut control).await {
                                return;
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(feature = "bench-support")]
#[doc(hidden)]
pub mod bench_support {
    use super::*;

    #[derive(Clone)]
    pub struct SnapshotInput {
        pub id: Uuid,
        pub version: i64,
        pub schedule: String,
        pub timezone: String,
        pub updated_at: DateTime<Utc>,
    }

    pub struct BenchSnapshot(Snapshot);

    impl BenchSnapshot {
        pub fn build(inputs: Vec<SnapshotInput>, version: i64, promoted_at: DateTime<Utc>) -> Self {
            let rows = inputs
                .into_iter()
                .map(|input| SnapshotRow {
                    id: input.id,
                    version: input.version,
                    schedule: input.schedule,
                    timezone: input.timezone,
                    updated_at: input.updated_at,
                    request_config: serde_json::json!({}),
                })
                .collect();
            Self(build_snapshot(version, promoted_at, rows, None))
        }

        pub fn advance(&mut self, next: DateTime<Utc>) {
            let Reverse(due) = self.0.heap.pop().expect("due occurrence exists");
            self.0.advance_job(due.id, next);
        }

        pub fn job_count(&self) -> usize {
            self.0.jobs.len()
        }
    }

    pub fn parse_schedule(expression: &str, id: Uuid) -> Result<String, String> {
        cron::parse(expression, id)
            .map(|schedule| schedule.resolved().to_owned())
            .map_err(|error| error.to_string())
    }

    pub fn resolved_schedule(expression: &str, id: Uuid) -> Result<String, String> {
        cron::resolve(expression, id).map_err(|error| error.to_string())
    }

    pub struct BenchSchedule(cron::Schedule);

    impl BenchSchedule {
        pub fn parse(expression: &str, id: Uuid) -> Result<Self, String> {
            cron::parse(expression, id)
                .map(Self)
                .map_err(|error| error.to_string())
        }

        pub fn next_occurrence(
            &self,
            timezone: &jiff::tz::TimeZone,
            after: DateTime<Utc>,
        ) -> Result<DateTime<Utc>, String> {
            cron::next_occurrence(self.0.cron(), timezone, after).map_err(|error| error.to_string())
        }
    }
}

#[cfg(test)]
mod tests;
