use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, types::Uuid};
use utoipa::{IntoParams, ToSchema};

#[derive(Serialize, ToSchema)]
pub(super) struct CreatedJob {
    pub(super) id: Uuid,
}

#[derive(Serialize, ToSchema)]
pub(super) struct TriggerResponse {
    pub(super) jobs_triggered: i64,
    pub(super) executions_queued: i64,
}

/// Nodes whose PostgreSQL membership leases are currently valid.
#[derive(Serialize, ToSchema)]
pub(super) struct SchedulerNode {
    pub(super) id: Uuid,
    pub(super) hostname: Option<String>,
    pub(super) ip_address: Option<String>,
    pub(super) http_port: Option<i32>,
    pub(super) started_at: DateTime<Utc>,
    pub(super) lease_until: DateTime<Utc>,
    /// master when this node holds the valid leadership grant, worker otherwise.
    pub(super) role: String,
}

#[derive(Serialize, ToSchema)]
pub(super) struct SchedulerNodeList {
    pub(super) items: Vec<SchedulerNode>,
    pub(super) count: usize,
}

#[derive(Serialize, ToSchema)]
pub(super) struct JobSummary {
    id: Uuid,
    name: String,
    description: Option<String>,
    owner: Option<String>,
    schedule: String,
    /// Schedule with every supported H placeholder replaced by its deterministic decimal value.
    resolved_schedule: String,
    timezone: String,
    enabled: bool,
    url: String,
    method: String,
    /// HTTP headers with string values.
    headers: Value,
    /// Query parameters with string values.
    query_params: Value,
    body: Option<Value>,
    /// Request timeout in seconds (1–3600).
    #[schema(minimum = 1, maximum = 3600)]
    timeout_seconds: i32,
    /// Maximum delivery attempts (at least 1).
    #[schema(minimum = 1)]
    max_attempts: i32,
    /// Delay between retries in seconds (0–86400).
    #[schema(minimum = 0, maximum = 86400)]
    retry_backoff_seconds: i32,
    version: i64,
}

/// Job list items omit headers, query parameters, and request bodies.
#[derive(Serialize, ToSchema)]
pub(super) struct JobListItem {
    id: Uuid,
    name: String,
    description: Option<String>,
    owner: Option<String>,
    schedule: String,
    /// Schedule with every supported H placeholder replaced by its deterministic decimal value.
    resolved_schedule: String,
    timezone: String,
    enabled: bool,
    url: String,
    method: String,
    /// Request timeout in seconds (1–3600).
    #[schema(minimum = 1, maximum = 3600)]
    timeout_seconds: i32,
    /// Maximum delivery attempts (at least 1).
    #[schema(minimum = 1)]
    max_attempts: i32,
    /// Delay between retries in seconds (0–86400).
    #[schema(minimum = 0, maximum = 86400)]
    retry_backoff_seconds: i32,
    version: i64,
}

#[derive(sqlx::FromRow)]
pub(super) struct JobSummaryRow {
    id: Uuid,
    name: String,
    description: Option<String>,
    owner: Option<String>,
    schedule: String,
    timezone: String,
    enabled: bool,
    url: String,
    method: String,
    headers: Value,
    query_params: Value,
    body: Option<Value>,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
    version: i64,
}

impl JobSummaryRow {
    pub(super) fn into_summary(self) -> Result<JobSummary, String> {
        let resolved_schedule =
            crate::scheduler::cron::resolve(&self.schedule, self.id).map_err(|error| {
                tracing::error!(job_id = %self.id, %error, "Stored job schedule is invalid");
                error.to_string()
            })?;

        Ok(JobSummary {
            id: self.id,
            name: self.name,
            description: self.description,
            owner: self.owner,
            schedule: self.schedule,
            resolved_schedule,
            timezone: self.timezone,
            enabled: self.enabled,
            url: self.url,
            method: self.method,
            headers: self.headers,
            query_params: self.query_params,
            body: self.body,
            timeout_seconds: self.timeout_seconds,
            max_attempts: self.max_attempts,
            retry_backoff_seconds: self.retry_backoff_seconds,
            version: self.version,
        })
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct JobListItemRow {
    id: Uuid,
    name: String,
    description: Option<String>,
    owner: Option<String>,
    schedule: String,
    timezone: String,
    enabled: bool,
    url: String,
    method: String,
    timeout_seconds: i32,
    max_attempts: i32,
    retry_backoff_seconds: i32,
    version: i64,
}

impl JobListItemRow {
    pub(super) fn into_item(self) -> Result<JobListItem, String> {
        let resolved_schedule =
            crate::scheduler::cron::resolve(&self.schedule, self.id).map_err(|error| {
                tracing::error!(job_id = %self.id, %error, "Stored job schedule is invalid");
                error.to_string()
            })?;

        Ok(JobListItem {
            id: self.id,
            name: self.name,
            description: self.description,
            owner: self.owner,
            schedule: self.schedule,
            resolved_schedule,
            timezone: self.timezone,
            enabled: self.enabled,
            url: self.url,
            method: self.method,
            timeout_seconds: self.timeout_seconds,
            max_attempts: self.max_attempts,
            retry_backoff_seconds: self.retry_backoff_seconds,
            version: self.version,
        })
    }
}

#[derive(Serialize, ToSchema)]
pub(super) struct JobPage {
    pub(super) items: Vec<JobListItem>,
    pub(super) limit: i64,
    pub(super) offset: i64,
    pub(super) has_more: bool,
}

/// Execution history intentionally omits the request snapshot and response body.
#[derive(Serialize, ToSchema, FromRow)]
pub(super) struct ExecutionSummary {
    id: Uuid,
    job_id: Uuid,
    job_version: i64,
    scheduled_at: DateTime<Utc>,
    /// pending, running, retry_pending, succeeded, failed, interrupted, or unknown.
    status: String,
    worker_id: Option<Uuid>,
    claim_token: Option<Uuid>,
    attempt: i32,
    next_attempt_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    heartbeat_at: Option<DateTime<Utc>>,
    lease_until: Option<DateTime<Utc>>,
    duration_ms: Option<i64>,
    http_status_code: Option<i16>,
    error_code: Option<String>,
    error_message: Option<String>,
    termination_reason: Option<String>,
    created_at: DateTime<Utc>,
    /// scheduled or manual.
    trigger_kind: String,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(super) struct PaginationQuery {
    /// Maximum number of results (1–100).
    #[serde(default = "default_page_limit")]
    #[param(default = 25, minimum = 1, maximum = 100)]
    pub(super) limit: i64,
    /// Number of results to skip, starting at zero.
    #[serde(default)]
    #[param(default = 0, minimum = 0)]
    pub(super) offset: i64,
}

fn default_page_limit() -> i64 {
    25
}

#[derive(Serialize, ToSchema)]
pub(super) struct ExecutionPage {
    pub(super) items: Vec<ExecutionSummary>,
    pub(super) limit: i64,
    pub(super) offset: i64,
    pub(super) has_more: bool,
}

/// One claimed attempt for an execution; its result fields describe only this attempt.
#[derive(Serialize, ToSchema, FromRow)]
pub(super) struct ExecutionAttempt {
    execution_id: Uuid,
    attempt: i32,
    status: String,
    started_at: Option<DateTime<Utc>>,
    finished_at: DateTime<Utc>,
    duration_ms: Option<i64>,
    http_status_code: Option<i16>,
    error_code: Option<String>,
    termination_reason: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct ExecutionDetails {
    #[serde(flatten)]
    pub(super) execution: ExecutionSummary,
    pub(super) attempts: Vec<ExecutionAttempt>,
}
