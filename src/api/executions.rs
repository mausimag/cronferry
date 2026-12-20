use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use sqlx::{PgPool, types::Uuid};

use super::schemas::{
    ExecutionAttempt, ExecutionDetails, ExecutionPage, ExecutionSummary, PaginationQuery,
    TriggerResponse,
};
use super::{AppState, authorize, internal};

#[utoipa::path(
    post,
    path = "/v1/jobs/{id}/trigger",
    tag = "Jobs",
    summary = "Trigger an enabled job immediately",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 202, description = "Executions queued", body = TriggerResponse),
        (status = 400, description = "Invalid job ID", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 404, description = "Job not found", body = String, content_type = "text/plain"),
        (status = 409, description = "Job disabled", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn trigger_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<(StatusCode, Json<TriggerResponse>), (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    trigger_jobs(&state.pool, Some(id)).await
}

#[utoipa::path(
    post,
    path = "/v1/jobs/trigger-all",
    tag = "Jobs",
    summary = "Trigger every active job once",
    security(("api_key" = [])),
    responses(
        (status = 202, description = "Executions queued", body = TriggerResponse),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn trigger_all_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<TriggerResponse>), (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    trigger_jobs(&state.pool, None).await
}

async fn trigger_jobs(
    pool: &PgPool,
    id: Option<Uuid>,
) -> Result<(StatusCode, Json<TriggerResponse>), (StatusCode, String)> {
    let mut tx = pool.begin().await.map_err(internal)?;

    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(internal)?;

    let job_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id
         FROM jobs
         WHERE deleted_at IS NULL
           AND enabled
           AND ($1::uuid IS NULL OR id = $1)
         ORDER BY id",
    )
    .bind(id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal)?;

    if let Some(id) = id
        && job_ids.is_empty()
    {
        let enabled: Option<bool> = sqlx::query_scalar(
            "SELECT enabled
             FROM jobs
             WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal)?;

        return match enabled {
            Some(false) => Err((StatusCode::CONFLICT, "job is disabled".into())),
            _ => Err((StatusCode::NOT_FOUND, "job not found".into())),
        };
    }

    let jobs_triggered = i64::try_from(job_ids.len()).map_err(internal)?;
    let execution_ids: Vec<Uuid> = job_ids.iter().map(|_| Uuid::now_v7()).collect();

    if !job_ids.is_empty() {
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(internal)?;

        let result = sqlx::query(
            "WITH inserted_at AS (SELECT clock_timestamp() AS at)
             INSERT INTO job_executions (
                 id, job_id, job_version, scheduled_at, status, next_attempt_at,
                 request_config, trigger_kind
             )
             SELECT input.execution_id,
                    job.id,
                    job.version,
                    inserted_at.at,
                    'pending',
                    inserted_at.at,
                    jsonb_build_object(
                        'url', job.url,
                        'method', job.method,
                        'headers', job.headers,
                        'query_params', job.query_params,
                        'body', job.body,
                        'timeout_seconds', job.timeout_seconds,
                        'max_attempts', job.max_attempts,
                        'retry_backoff_seconds', job.retry_backoff_seconds
                    ),
                    'manual'
             FROM UNNEST($1::uuid[], $2::uuid[]) AS input(execution_id, job_id)
             JOIN jobs AS job ON job.id = input.job_id
             CROSS JOIN inserted_at",
        )
        .bind(&execution_ids)
        .bind(&job_ids)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;

        if result.rows_affected() != job_ids.len() as u64 {
            return Err(internal(format!(
                "manual dispatch inserted {} rows for {} selected jobs",
                result.rows_affected(),
                job_ids.len()
            )));
        }
    }

    tx.commit().await.map_err(internal)?;

    Ok((
        StatusCode::ACCEPTED,
        Json(TriggerResponse {
            jobs_triggered,
            executions_queued: jobs_triggered,
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/v1/jobs/{id}/executions",
    tag = "Executions",
    summary = "List executions for a job using offset pagination",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Job ID"), PaginationQuery),
    responses(
        (status = 200, description = "Execution history page", body = ExecutionPage),
        (status = 400, description = "Invalid job ID or pagination", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn list_executions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(pagination): Query<PaginationQuery>,
) -> Result<Json<ExecutionPage>, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    if !(1..=100).contains(&pagination.limit) || pagination.offset < 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "limit must be 1–100 and offset must be non-negative".into(),
        ));
    }

    let mut executions = sqlx::query_as::<_, ExecutionSummary>(
        "SELECT id, job_id, job_version, scheduled_at, status, worker_id,
                claim_token, attempt, next_attempt_at, started_at, finished_at, heartbeat_at,
                lease_until, duration_ms, http_status_code, error_code, error_message,
                termination_reason, created_at, trigger_kind
         FROM job_executions
         WHERE job_id = $1
         ORDER BY scheduled_at DESC, id DESC
         LIMIT $2 OFFSET $3",
    )
    .bind(id)
    .bind(pagination.limit + 1)
    .bind(pagination.offset)
    .fetch_all(&state.pool)
    .await
    .map_err(internal)?;

    let has_more = executions.len() > pagination.limit as usize;
    executions.truncate(pagination.limit as usize);

    Ok(Json(ExecutionPage {
        items: executions,
        limit: pagination.limit,
        offset: pagination.offset,
        has_more,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/executions/{id}",
    tag = "Executions",
    summary = "Read an execution and its attempts",
    security(("api_key" = [])),
    params(("id" = Uuid, Path, description = "Execution ID")),
    responses(
        (status = 200, description = "Execution details", body = ExecutionDetails),
        (status = 400, description = "Invalid execution ID", body = String, content_type = "text/plain"),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 404, description = "Execution not found", body = String, content_type = "text/plain"),
        (status = 500, description = "Internal server error", body = String, content_type = "text/plain"),
        (status = 503, description = "Service is shutting down")
    )
)]
pub(super) async fn get_execution(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Json<ExecutionDetails>, (StatusCode, String)> {
    authorize(&headers, &state).map_err(|s| (s, "missing or invalid x-api-key".into()))?;

    let execution = sqlx::query_as::<_, ExecutionSummary>(
        "SELECT id, job_id, job_version, scheduled_at, status, worker_id,
                claim_token, attempt, next_attempt_at, started_at, finished_at, heartbeat_at,
                lease_until, duration_ms, http_status_code, error_code, error_message,
                termination_reason, created_at, trigger_kind
         FROM job_executions
         WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&state.pool)
    .await
    .map_err(internal)?
    .ok_or((StatusCode::NOT_FOUND, "execution not found".into()))?;

    let attempts = sqlx::query_as::<_, ExecutionAttempt>(
        "SELECT execution_id, attempt, status, started_at, finished_at, duration_ms,
                http_status_code, error_code, termination_reason
         FROM execution_attempts
         WHERE execution_id = $1
         ORDER BY attempt",
    )
    .bind(id)
    .fetch_all(&state.pool)
    .await
    .map_err(internal)?;

    Ok(Json(ExecutionDetails {
        execution,
        attempts,
    }))
}
