use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{Row, types::Uuid};
use utoipa::ToSchema;

use super::schemas::{
    CreatedJob, JobListItem, JobListItemRow, JobPage, JobSummary, JobSummaryRow, PaginationQuery,
};
use super::{AppState, authorize, internal};

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct JobInput {
    /// Unique active job name, using lowercase letters, digits, hyphens and underscores.
    #[schema(
        example = "daily-report",
        pattern = "^[a-z0-9][a-z0-9_-]{0,62}$",
        max_length = 63
    )]
    name: String,
    description: Option<String>,
    owner: Option<String>,
    /// Five-field crontab expression (zero seconds) or six-field expression (seconds first)
    /// that resolves to a future occurrence. Uppercase H is supported as a whole field in
    /// seconds, minutes, and hours.
    #[schema(example = "0 9 * * *")]
    schedule: String,
    #[serde(default = "default_timezone")]
    #[schema(default = "UTC")]
    timezone: String,
    #[serde(default = "enabled_default")]
    #[schema(default = true)]
    enabled: bool,
    #[schema(example = "https://example.com/run")]
    url: String,
    #[serde(default = "default_method")]
    #[schema(default = "POST")]
    method: String,
    /// HTTP headers with string values, or whole-value `${CRON_VAR_NAME}` secret placeholders.
    /// Host and Idempotency-Key are reserved.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    headers: Value,
    /// Query parameters with string values.
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    query_params: Value,
    body: Option<Value>,
    /// Request timeout in seconds (1–3600).
    #[serde(default = "default_timeout")]
    #[schema(default = 30, minimum = 1, maximum = 3600)]
    timeout_seconds: i32,
    /// Maximum delivery attempts (at least 1).
    #[serde(default = "default_attempts")]
    #[schema(default = 1, minimum = 1)]
    max_attempts: i32,
    /// Delay between retries in seconds (0–86400).
    #[serde(default = "default_backoff")]
    #[schema(default = 30, minimum = 0, maximum = 86400)]
    retry_backoff_seconds: i32,
}

fn default_timezone() -> String {
    "UTC".into()
}

fn enabled_default() -> bool {
    true
}

fn default_method() -> String {
    "POST".into()
}

fn empty_object() -> Value {
    serde_json::json!({})
}

fn default_timeout() -> i32 {
    30
}

fn default_attempts() -> i32 {
    1
}

fn default_backoff() -> i32 {
    30
}

fn validate(input: &JobInput, job_id: Uuid) -> Result<(), String> {
    if !crate::validation::valid_job_name(&input.name) {
        return Err("name must match [a-z0-9][a-z0-9_-]{0,62}".into());
    }

    crate::validation::validate_schedule(&input.schedule, &input.timezone, job_id)?;

    if !(crate::validation::MIN_TIMEOUT_SECONDS..=crate::validation::MAX_TIMEOUT_SECONDS)
        .contains(&i64::from(input.timeout_seconds))
    {
        return Err("timeout_seconds must be between 1 and 3600".into());
    }
    if i64::from(input.max_attempts) < crate::validation::MIN_MAX_ATTEMPTS {
        return Err("max_attempts must be at least 1".into());
    }
    if !(crate::validation::MIN_RETRY_BACKOFF_SECONDS
        ..=crate::validation::MAX_RETRY_BACKOFF_SECONDS)
        .contains(&i64::from(input.retry_backoff_seconds))
    {
        return Err("retry_backoff_seconds must be between 0 and 86400".into());
    }

    crate::validation::validate_request(
        &input.url,
        &input.method,
        &input.headers,
        &input.query_params,
    )
}

#[utoipa::path(
    post,
    path = "/v1/jobs",
    tag = "Jobs",
    summary = "Create a cron schedule",
    security(("api_key" = [])),
    request_body = JobInput,
    responses(
        (status = 201, description = "Job created", body = CreatedJob),
        (status = 400, description = "Malformed JSON", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 409, description = "Job name already exists", body = String, content_type = "text/plain"),
        (status = 413, description = "Request body too large", body = String, content_type = "text/plain"),
        (status = 415, description = "Unsupported content type", body = String, content_type = "text/plain"),
        (status = 422, description = "Invalid job or request configuration", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn create_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<JobInput>,
) -> Result<(StatusCode, Json<CreatedJob>), (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;
    let id = Uuid::now_v7();
    validate(&input, id).map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, e))?;

    let mut tx = state.pool.begin().await.map_err(internal)?;

    sqlx::query(
        "INSERT INTO jobs (
             id, name, description, owner, schedule, timezone, enabled,
             url, method, headers, query_params, body,
             timeout_seconds, max_attempts, retry_backoff_seconds
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
    )
    .bind(id)
    .bind(&input.name)
    .bind(&input.description)
    .bind(&input.owner)
    .bind(&input.schedule)
    .bind(&input.timezone)
    .bind(input.enabled)
    .bind(&input.url)
    .bind(&input.method)
    .bind(&input.headers)
    .bind(&input.query_params)
    .bind(&input.body)
    .bind(input.timeout_seconds)
    .bind(input.max_attempts)
    .bind(input.retry_backoff_seconds)
    .execute(&mut *tx)
    .await
    .map_err(job_write_error)?;

    bump_version(&mut tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;

    Ok((StatusCode::CREATED, Json(CreatedJob { id })))
}

#[utoipa::path(
    get,
    path = "/v1/jobs",
    tag = "Jobs",
    summary = "List non-deleted jobs using offset pagination",
    security(("api_key" = [])),
    params(PaginationQuery),
    responses(
        (status = 200, description = "Job list page", body = JobPage),
        (status = 400, description = "Invalid pagination", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn list_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(pagination): Query<PaginationQuery>,
) -> Result<Json<JobPage>, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    if !(1..=100).contains(&pagination.limit) || pagination.offset < 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "limit must be 1–100 and offset must be non-negative".into(),
        ));
    }

    let mut rows = sqlx::query_as::<_, JobListItemRow>(
        "SELECT id, name, description, owner, schedule, timezone, enabled,
                url, method, timeout_seconds, max_attempts, retry_backoff_seconds,
                version
         FROM jobs
         WHERE deleted_at IS NULL
         ORDER BY created_at DESC, id DESC
         LIMIT $1 OFFSET $2",
    )
    .bind(pagination.limit + 1)
    .bind(pagination.offset)
    .fetch_all(&state.pool)
    .await
    .map_err(internal)?;

    let has_more = rows.len() > pagination.limit as usize;
    rows.truncate(pagination.limit as usize);
    let items = rows
        .into_iter()
        .map(JobListItemRow::into_item)
        .collect::<Result<Vec<JobListItem>, String>>()
        .map_err(internal)?;

    Ok(Json(JobPage {
        items,
        limit: pagination.limit,
        offset: pagination.offset,
        has_more,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/jobs/{id}",
    tag = "Jobs",
    summary = "Read a job and its request configuration",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 200, description = "Job details", body = JobSummary),
        (status = 400, description = "Invalid job ID", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 404, description = "Job not found", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn get_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Json<JobSummary>, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    let row = sqlx::query_as::<_, JobSummaryRow>(
        "SELECT id, name, description, owner, schedule, timezone, enabled,
                url, method, headers, query_params, body,
                timeout_seconds, max_attempts, retry_backoff_seconds,
                version
         FROM jobs
         WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .fetch_optional(&state.pool)
    .await
    .map_err(internal)?
    .ok_or((StatusCode::NOT_FOUND, "job not found".into()))?;
    let job = row.into_summary().map_err(internal)?;

    Ok(Json(job))
}

#[utoipa::path(
    put,
    path = "/v1/jobs/{id}",
    tag = "Jobs",
    summary = "Replace a job configuration",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Job ID")),
    request_body = JobInput,
    responses(
        (status = 204, description = "Job updated"),
        (status = 400, description = "Invalid job ID or malformed JSON", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 404, description = "Job not found", body = String, content_type = "text/plain"),
        (status = 409, description = "Job name already exists", body = String, content_type = "text/plain"),
        (status = 413, description = "Request body too large", body = String, content_type = "text/plain"),
        (status = 415, description = "Unsupported content type", body = String, content_type = "text/plain"),
        (status = 422, description = "Invalid job or request configuration", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn update_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(input): Json<JobInput>,
) -> Result<StatusCode, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;
    validate(&input, id).map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, e))?;

    let mut tx = state.pool.begin().await.map_err(internal)?;

    let existing = sqlx::query(
        "SELECT name,
                description,
                owner,
                schedule,
                timezone,
                enabled,
                url,
                method,
                headers,
                query_params,
                body,
                timeout_seconds,
                max_attempts,
                retry_backoff_seconds
         FROM jobs
         WHERE id = $1 AND deleted_at IS NULL
         FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?
    .ok_or((StatusCode::NOT_FOUND, "job not found".into()))?;

    let unchanged = existing.try_get::<String, _>("name").map_err(internal)? == input.name
        && existing
            .try_get::<Option<String>, _>("description")
            .map_err(internal)?
            == input.description
        && existing
            .try_get::<Option<String>, _>("owner")
            .map_err(internal)?
            == input.owner
        && existing
            .try_get::<String, _>("schedule")
            .map_err(internal)?
            == input.schedule
        && existing
            .try_get::<String, _>("timezone")
            .map_err(internal)?
            == input.timezone
        && existing.try_get::<bool, _>("enabled").map_err(internal)? == input.enabled
        && existing.try_get::<String, _>("url").map_err(internal)? == input.url
        && existing.try_get::<String, _>("method").map_err(internal)? == input.method
        && existing.try_get::<Value, _>("headers").map_err(internal)? == input.headers
        && existing
            .try_get::<Value, _>("query_params")
            .map_err(internal)?
            == input.query_params
        && existing
            .try_get::<Option<Value>, _>("body")
            .map_err(internal)?
            == input.body
        && existing
            .try_get::<i32, _>("timeout_seconds")
            .map_err(internal)?
            == input.timeout_seconds
        && existing
            .try_get::<i32, _>("max_attempts")
            .map_err(internal)?
            == input.max_attempts
        && existing
            .try_get::<i32, _>("retry_backoff_seconds")
            .map_err(internal)?
            == input.retry_backoff_seconds;

    if unchanged {
        return Ok(StatusCode::NO_CONTENT);
    }

    sqlx::query(
        "UPDATE jobs
         SET name = $2,
             description = $3,
             owner = $4,
             schedule = $5,
             timezone = $6,
             enabled = $7,
             url = $8,
             method = $9,
             headers = $10,
             query_params = $11,
             body = $12,
             timeout_seconds = $13,
             max_attempts = $14,
             retry_backoff_seconds = $15,
             version = version + 1,
             updated_at = clock_timestamp()
         WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(&input.name)
    .bind(&input.description)
    .bind(&input.owner)
    .bind(&input.schedule)
    .bind(&input.timezone)
    .bind(input.enabled)
    .bind(&input.url)
    .bind(&input.method)
    .bind(&input.headers)
    .bind(&input.query_params)
    .bind(&input.body)
    .bind(input.timeout_seconds)
    .bind(input.max_attempts)
    .bind(input.retry_backoff_seconds)
    .execute(&mut *tx)
    .await
    .map_err(job_write_error)?;

    bump_version(&mut tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/v1/jobs/{id}",
    tag = "Jobs",
    summary = "Soft-delete a job",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 204, description = "Job deleted"),
        (status = 400, description = "Invalid job ID", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 404, description = "Job not found", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn delete_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    let mut tx = state.pool.begin().await.map_err(internal)?;

    let result = sqlx::query(
        "UPDATE jobs
         SET enabled = false,
             deleted_at = clock_timestamp(),
             updated_at = clock_timestamp(),
             version = version + 1
         WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;

    if result.rows_affected() == 0 {
        return Err((StatusCode::NOT_FOUND, "job not found".into()));
    }

    bump_version(&mut tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;

    Ok(StatusCode::NO_CONTENT)
}

async fn bump_version(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE scheduler_state SET version=version+1 WHERE id=1")
        .execute(&mut **tx)
        .await
        .map(|_| ())
}

fn job_write_error(error: sqlx::Error) -> (StatusCode, String) {
    if error.as_database_error().is_some_and(|error| {
        error.is_unique_violation() && error.constraint() == Some("idx_jobs_active_name")
    }) {
        (StatusCode::CONFLICT, "job name already exists".into())
    } else {
        internal(error)
    }
}
