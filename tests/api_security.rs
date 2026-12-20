use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use cronferry::api;
use serde_json::Value;
use sqlx::{PgPool, types::Uuid};
use std::sync::{Arc, atomic::AtomicBool};
use tower::ServiceExt;

const API_KEY: &str = "integration-test-key-at-least-32-characters";

#[sqlx::test(migrations = "./migrations")]
async fn execution_history_never_returns_request_secrets_or_response_body(pool: PgPool) {
    let job_id = Uuid::new_v4();
    let execution_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO jobs(id,name,schedule,timezone,url)
         VALUES($1,'history-test','* * * * *','UTC','https://example.com')",
    )
    .bind(job_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO job_executions (
             id, job_id, job_version, scheduled_at, status, request_config, response_body
         ) VALUES ($1, $2, 1, now(), 'failed', $3, $4)",
    )
    .bind(execution_id)
    .bind(job_id)
    .bind(serde_json::json!({
        "url": "https://example.com",
        "headers": {"authorization": "never-return-this-secret"},
    }))
    .bind("private response body")
    .execute(&pool)
    .await
    .unwrap();

    let app = api::router(pool, API_KEY.to_owned());
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/executions/{execution_id}"))
                .header("x-api-key", API_KEY)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["id"], execution_id.to_string());
    assert_eq!(value["status"], "failed");
    assert_eq!(value["attempts"], serde_json::json!([]));
    assert!(value.get("request_config").is_none());
    assert!(value.get("response_body").is_none());
    assert!(!String::from_utf8_lossy(&body).contains("never-return-this-secret"));
    assert!(!String::from_utf8_lossy(&body).contains("private response body"));

    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{job_id}/executions"))
                .header("x-api-key", API_KEY)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let history: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(history["items"][0]["id"], execution_id.to_string());
    assert!(history["items"][0].get("request_config").is_none());
    assert!(history["items"][0].get("response_body").is_none());
    assert!(history["items"][0].get("attempts").is_none());
    assert_eq!(history["limit"], 25);
    assert_eq!(history["offset"], 0);
    assert_eq!(history["has_more"], false);
    assert!(history.get("total").is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn history_rejects_requests_without_the_admin_key(pool: PgPool) {
    let response = api::router(pool, API_KEY.to_owned())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/executions/{}", Uuid::new_v4()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[sqlx::test(migrations = "./migrations")]
async fn readiness_goes_down_when_shutdown_starts(pool: PgPool) {
    let draining = Arc::new(AtomicBool::new(true));
    let response = api::router_with_draining(pool, API_KEY.to_owned(), draining)
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[sqlx::test(migrations = "./migrations")]
async fn manual_triggers_enqueue_one_execution_per_active_job_and_preserve_schedule_state(
    pool: PgPool,
) {
    let active = Uuid::new_v4();
    let other_active = Uuid::new_v4();
    let disabled = Uuid::new_v4();
    let deleted = Uuid::new_v4();

    for (id, name, enabled, deleted) in [
        (active, "active", true, false),
        (other_active, "other-active", true, false),
        (disabled, "disabled", false, false),
        (deleted, "deleted", false, true),
    ] {
        sqlx::query(
            "INSERT INTO jobs (id, name, schedule, enabled, deleted_at, url)
             VALUES ($1, $2, '* * * * *', $3, CASE WHEN $4 THEN now() END, $5)",
        )
        .bind(id)
        .bind(name)
        .bind(enabled)
        .bind(deleted)
        .bind(format!("https://example.com/{name}"))
        .execute(&pool)
        .await
        .unwrap();
    }

    let app = api::router(pool.clone(), API_KEY.to_owned());

    for (uri, key, expected) in [
        (
            format!("/v1/jobs/{active}/trigger"),
            None,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "/v1/jobs/trigger-all".into(),
            None,
            StatusCode::UNAUTHORIZED,
        ),
        (
            format!("/v1/jobs/{disabled}/trigger"),
            Some(API_KEY),
            StatusCode::CONFLICT,
        ),
        (
            format!("/v1/jobs/{deleted}/trigger"),
            Some(API_KEY),
            StatusCode::NOT_FOUND,
        ),
        (
            format!("/v1/jobs/{}/trigger", Uuid::new_v4()),
            Some(API_KEY),
            StatusCode::NOT_FOUND,
        ),
        (
            format!("/v1/jobs/{active}/trigger"),
            Some(API_KEY),
            StatusCode::ACCEPTED,
        ),
        (
            "/v1/jobs/trigger-all".into(),
            Some(API_KEY),
            StatusCode::ACCEPTED,
        ),
    ] {
        let bulk = uri == "/v1/jobs/trigger-all";
        let mut request = Request::builder().method("POST").uri(uri);
        if let Some(key) = key {
            request = request.header("x-api-key", key);
        }

        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);

        if expected == StatusCode::ACCEPTED {
            let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                value,
                if bulk {
                    serde_json::json!({"jobs_triggered": 2, "executions_queued": 2})
                } else {
                    serde_json::json!({"jobs_triggered": 1, "executions_queued": 1})
                }
            );
        }
    }

    let (total, correct, first_count, other_count): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*),
                count(*) FILTER (
                    WHERE job_id IN ($1, $2) AND trigger_kind = 'manual' AND status = 'pending'
                      AND request_config ? 'url'
                      AND next_attempt_at = scheduled_at
                ),
                count(*) FILTER (WHERE job_id = $1), count(*) FILTER (WHERE job_id = $2)
         FROM job_executions",
    )
    .bind(active)
    .bind(other_active)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!((total, correct, first_count, other_count), (3, 3, 2, 1));

    let snapshot_matches: bool = sqlx::query_scalar(
        "SELECT bool_and(e.request_config->>'url' = j.url)
         FROM job_executions e
         JOIN jobs j ON j.id = e.job_id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(snapshot_matches);

    let ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM job_executions")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(ids.iter().all(|id| id.get_version_num() == 7));
    let unique: std::collections::HashSet<Uuid> = ids.iter().copied().collect();
    assert_eq!(unique.len(), ids.len());

    let unchanged: bool = sqlx::query_scalar("SELECT bool_and(version=1) FROM jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(unchanged);

    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 0);
}
