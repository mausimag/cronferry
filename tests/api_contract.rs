// Integration-test helpers are not recognized by Clippy's allow-unwrap-in-tests.
#![cfg_attr(test, allow(clippy::unwrap_used))]

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::Response,
};
use chrono::{DateTime, Utc};
use cronferry::api;
use serde_json::{Value, json};
use sqlx::{PgPool, types::Uuid};
use tower::ServiceExt;

const API_KEY: &str = "integration-test-key-at-least-32-characters";

async fn request(app: &Router, method: &str, path: &str, body: Option<Value>) -> Response {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("x-api-key", API_KEY);
    let body = if let Some(body) = body {
        request = request.header("content-type", "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };

    app.clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn scheduler_node_list_requires_auth_and_returns_only_live_leases(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/nodes")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let live = Uuid::now_v7();
    let expired = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO scheduler_nodes (id, lease_until, hostname, http_port)
         VALUES ($1, now() + interval '30 seconds', 'node-a', 8080),
                ($2, now() - interval '1 second', 'old-node', 8081)",
    )
    .bind(live)
    .bind(expired)
    .execute(&pool)
    .await
    .unwrap();

    let wrong_key = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/nodes")
                .header("x-api-key", "wrong-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_key.status(), StatusCode::UNAUTHORIZED);

    let response = request(&app, "GET", "/v1/nodes", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["count"], 1);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    assert_eq!(body["items"][0]["id"], live.to_string());
    assert_eq!(body["items"][0]["hostname"], "node-a");
    assert_eq!(body["items"][0]["http_port"], 8080);
    assert_eq!(body["items"][0]["role"], "worker");

    sqlx::query(
        "UPDATE scheduler_leader
         SET node_id = $1, epoch = 1,
             promoted_at = clock_timestamp(),
             lease_until = clock_timestamp() + interval '30 seconds'
         WHERE id = 1",
    )
    .bind(live)
    .execute(&pool)
    .await
    .unwrap();
    let body = json_body(request(&app, "GET", "/v1/nodes", None).await).await;
    assert_eq!(body["items"][0]["role"], "master");
    assert_eq!(body["items"].as_array().unwrap().len(), 1);

    sqlx::query(
        "UPDATE scheduler_leader
         SET lease_until = clock_timestamp() - interval '1 second'
         WHERE id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    let body = json_body(request(&app, "GET", "/v1/nodes", None).await).await;
    assert_eq!(body["items"][0]["role"], "worker");
}

async fn json_body(response: Response) -> Value {
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn job_input(name: &str) -> Value {
    json!({
        "name": name,
        "schedule": "* * * * *",
        "url": "https://example.com",
        "method": "GET"
    })
}

#[sqlx::test(migrations = "./migrations")]
async fn job_names_are_validated_and_unique_without_changing_uuid_identity(pool: PgPool) {
    let app = api::router(pool, API_KEY.into());
    let response = request(&app, "POST", "/v1/jobs", Some(job_input("daily-report_1"))).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    assert_eq!(id.get_version_num(), 7);

    let response = request(&app, "POST", "/v1/jobs", Some(job_input("daily-report_1"))).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = request(&app, "POST", "/v1/jobs", Some(job_input("Invalid Name"))).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let uri = format!("/v1/jobs/{id}");
    let response = request(&app, "PUT", &uri, Some(job_input("renamed-job"))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let response = request(&app, "GET", &uri, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let job = json_body(response).await;
    assert_eq!(job["id"], id.to_string());
    assert_eq!(job["name"], "renamed-job");
    assert_eq!(job["url"], "https://example.com");
    assert!(job.get("targets").is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn unschedulable_schedules_are_rejected_without_mutating_jobs(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());

    for (name, schedule, timezone) in [
        ("february-31", "0 0 31 2 *", "UTC"),
        ("seven-fields", "0 0 0 29 2 * *", "UTC"),
        ("bad-timezone", "* * * * *", "Mars/Olympus"),
    ] {
        let mut input = job_input(name);
        input["schedule"] = json!(schedule);
        input["timezone"] = json!(timezone);
        let response = request(&app, "POST", "/v1/jobs", Some(input)).await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 0);
    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 0);

    let mut leap_day = job_input("leap-day");
    leap_day["schedule"] = json!("0 0 29 2 *");
    let response = request(&app, "POST", "/v1/jobs", Some(leap_day)).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let uri = format!("/v1/jobs/{id}");

    for (schedule, timezone) in [
        ("0 0 31 2 *", "UTC"),
        ("0 0 0 29 2 * *", "UTC"),
        ("* * * * *", "Mars/Olympus"),
    ] {
        let mut input = job_input("leap-day");
        input["schedule"] = json!(schedule);
        input["timezone"] = json!(timezone);
        let response = request(&app, "PUT", &uri, Some(input)).await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    let response = request(&app, "GET", &uri, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let job = json_body(response).await;
    assert_eq!(job["schedule"], "0 0 29 2 *");
    assert_eq!(job["timezone"], "UTC");
    assert_eq!(job["version"], 1);
    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn request_limits_are_enforced_on_create_and_update(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());

    for (name, timeout, backoff, expected) in [
        ("min-bounds", 1, 0, StatusCode::CREATED),
        ("max-bounds", 3600, 86400, StatusCode::CREATED),
        ("timeout-zero", 0, 30, StatusCode::UNPROCESSABLE_ENTITY),
        ("timeout-high", 3601, 30, StatusCode::UNPROCESSABLE_ENTITY),
        ("backoff-negative", 30, -1, StatusCode::UNPROCESSABLE_ENTITY),
        ("backoff-high", 30, 86401, StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let mut input = job_input(name);
        input["timeout_seconds"] = json!(timeout);
        input["retry_backoff_seconds"] = json!(backoff);
        let response = request(&app, "POST", "/v1/jobs", Some(input)).await;
        assert_eq!(response.status(), expected, "create {name}");
    }

    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 2);
    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 2);

    let response = request(&app, "POST", "/v1/jobs", Some(job_input("update-limits"))).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let uri = format!("/v1/jobs/{id}");

    for (timeout, backoff, expected) in [
        (30, 30, StatusCode::NO_CONTENT),
        (1, 0, StatusCode::NO_CONTENT),
        (3600, 86400, StatusCode::NO_CONTENT),
        (0, 30, StatusCode::UNPROCESSABLE_ENTITY),
        (3601, 30, StatusCode::UNPROCESSABLE_ENTITY),
        (30, -1, StatusCode::UNPROCESSABLE_ENTITY),
        (30, 86401, StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let mut input = job_input("update-limits");
        input["timeout_seconds"] = json!(timeout);
        input["retry_backoff_seconds"] = json!(backoff);
        let response = request(&app, "PUT", &uri, Some(input)).await;
        assert_eq!(response.status(), expected, "update {timeout}/{backoff}");
    }

    let response = request(&app, "GET", &uri, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let job = json_body(response).await;
    assert_eq!(job["version"], 3);
    assert_eq!(job["timeout_seconds"], 3600);
    assert_eq!(job["retry_backoff_seconds"], 86400);
    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 5);
}

#[sqlx::test(migrations = "./migrations")]
async fn invalid_request_headers_and_query_values_are_rejected_without_mutation(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    let response = request(&app, "POST", "/v1/jobs", Some(job_input("valid-job"))).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = json_body(response).await;
    let id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let uri = format!("/v1/jobs/{id}");

    let invalid_cases = [
        ("headers", json!({"Host": "example.com"})),
        ("headers", json!({"hOsT": "example.com"})),
        ("headers", json!({"Idempotency-Key": "abc"})),
        ("headers", json!({"IDEMPOTENCY-KEY": "abc"})),
        ("headers", json!({"bad header": "value"})),
        ("headers", json!({"bad:name": "value"})),
        ("headers", json!({"x-test": "line\r\nbreak"})),
        ("headers", json!({"x-test": "café"})),
        ("headers", json!({"x-count": 1})),
        ("query_params", json!({"page": 1})),
        ("query_params", json!({"flag": true})),
        (
            "headers",
            json!({"authorization": "Bearer ${CRON_VAR_TOKEN}"}),
        ),
        ("headers", json!({"authorization": "${OTHER_TOKEN}"})),
    ];

    for (index, (field, value)) in invalid_cases.into_iter().enumerate() {
        let mut input = job_input(&format!("invalid-{index}"));
        input[field] = value.clone();
        let response = request(&app, "POST", "/v1/jobs", Some(input)).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "create case {index}"
        );

        let mut input = job_input("valid-job");
        input[field] = value;
        let response = request(&app, "PUT", &uri, Some(input)).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "update case {index}"
        );
    }

    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 1);
    let response = request(&app, "GET", &uri, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let job = json_body(response).await;
    assert_eq!(job["version"], 1);
    assert_eq!(job["url"], "https://example.com");
    assert_eq!(job["method"], "GET");
    let version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, 1);

    let mut valid_create = job_input("secret-reference");
    valid_create["headers"] = json!({"authorization": "${CRON_VAR_TOKEN}"});
    let response = request(&app, "POST", "/v1/jobs", Some(valid_create)).await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let mut valid_update = job_input("valid-job");
    valid_update["headers"] = json!({"authorization": "${CRON_VAR_TOKEN}"});
    valid_update["query_params"] = json!({"q": "value"});
    let response = request(&app, "PUT", &uri, Some(valid_update)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = request(&app, "GET", &uri, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let job = json_body(response).await;
    assert_eq!(job["version"], 2);
    assert_eq!(job["headers"]["authorization"], "${CRON_VAR_TOKEN}");
    assert_eq!(job["query_params"]["q"], "value");
}

#[sqlx::test(migrations = "./migrations")]
async fn execution_history_uses_offset_pagination_without_a_total_count(pool: PgPool) {
    let job_id = Uuid::now_v7();
    let scheduled_at = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    sqlx::query(
        "INSERT INTO jobs (id, name, schedule, url)
         VALUES ($1, 'pagination-test', '* * * * *', 'https://example.com')",
    )
    .bind(job_id)
    .execute(&pool)
    .await
    .unwrap();

    let mut ids = Vec::new();
    for _ in 0..5 {
        let id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO job_executions (
                 id, job_id, job_version, scheduled_at, status, request_config, trigger_kind
             ) VALUES ($1, $2, 1, $3, 'succeeded', $4, 'manual')",
        )
        .bind(id)
        .bind(job_id)
        .bind(scheduled_at)
        .bind(serde_json::json!({"url": "https://example.com"}))
        .execute(&pool)
        .await
        .unwrap();
        ids.push(id.to_string());
    }

    ids.sort_unstable_by(|a, b| b.cmp(a));
    let app = api::router(pool, API_KEY.into());
    let base = format!("/v1/jobs/{job_id}/executions");

    for offset in [0, 2, 4, 6] {
        let response = request(
            &app,
            "GET",
            &format!("{base}?limit=2&offset={offset}"),
            None,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let page = json_body(response).await;
        assert_eq!(page["limit"], 2);
        assert_eq!(page["offset"], offset);
        assert_eq!(page["has_more"], offset + 2 < ids.len());
        assert!(page.get("total").is_none());

        let received: Vec<&str> = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect();
        let expected: Vec<&str> = ids
            .iter()
            .skip(offset)
            .take(2)
            .map(String::as_str)
            .collect();
        assert_eq!(received, expected);
    }

    for query in ["limit=0", "limit=101", "offset=-1"] {
        let response = request(&app, "GET", &format!("{base}?{query}"), None).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

fn flat_job_input(name: &str) -> Value {
    json!({
        "name": name,
        "schedule": "0 9 * * *",
        "timezone": "UTC",
        "url": "https://example.com/run",
        "method": "POST",
        "headers": {"x-demo": "value"},
        "query_params": {"q": "1"},
        "body": {"kind": "demo"},
        "timeout_seconds": 10,
        "max_attempts": 2,
        "retry_backoff_seconds": 5
    })
}

#[sqlx::test(migrations = "./migrations")]
async fn flat_job_contract_one_endpoint_and_rejects_legacy_payloads(pool: PgPool) {
    let app = api::router(pool, API_KEY.into());

    let create = request(&app, "POST", "/v1/jobs", Some(flat_job_input("flat-job"))).await;
    assert_eq!(create.status(), StatusCode::CREATED);
    let created = json_body(create).await;
    let id = created["id"].as_str().expect("job id");
    let id = Uuid::parse_str(id).expect("uuid");

    let read = request(&app, "GET", &format!("/v1/jobs/{id}"), None).await;
    assert_eq!(read.status(), StatusCode::OK);
    let job = json_body(read).await;
    assert_eq!(job["url"], "https://example.com/run");
    assert_eq!(job["method"], "POST");
    assert_eq!(job["headers"]["x-demo"], "value");
    assert_eq!(job["query_params"]["q"], "1");
    assert_eq!(job["body"]["kind"], "demo");
    assert_eq!(job["timeout_seconds"], 10);
    assert_eq!(job["max_attempts"], 2);
    assert_eq!(job["retry_backoff_seconds"], 5);
    assert!(job.get("targets").is_none());

    let list = request(&app, "GET", "/v1/jobs", None).await;
    assert_eq!(list.status(), StatusCode::OK);
    let page = json_body(list).await;
    assert_eq!(page["items"][0]["url"], "https://example.com/run");
    assert!(page["items"][0].get("targets").is_none());
    assert!(page["items"][0].get("headers").is_none());
    assert!(page["items"][0].get("query_params").is_none());
    assert!(page["items"][0].get("body").is_none());

    let mut update = flat_job_input("flat-job");
    update["url"] = json!("https://example.com/updated");
    update["max_attempts"] = json!(4);
    let response = request(&app, "PUT", &format!("/v1/jobs/{id}"), Some(update)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let read = request(&app, "GET", &format!("/v1/jobs/{id}"), None).await;
    let job = json_body(read).await;
    assert_eq!(job["url"], "https://example.com/updated");
    assert_eq!(job["max_attempts"], 4);
    assert_eq!(job["version"], 2);

    let mut missing_url = flat_job_input("missing-url");
    missing_url.as_object_mut().unwrap().remove("url");
    let response = request(&app, "POST", "/v1/jobs", Some(missing_url)).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let legacy = json!({
        "name": "legacy-job",
        "schedule": "0 9 * * *",
        "timezone": "UTC",
        "targets": [{
            "name": "old-target",
            "url": "https://example.com",
            "method": "GET"
        }]
    });
    let response = request(&app, "POST", "/v1/jobs", Some(legacy)).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut mixed = flat_job_input("mixed-job");
    mixed["targets"] = json!([{"name": "old-target", "url": "https://example.com"}]);
    let response = request(&app, "POST", "/v1/jobs", Some(mixed)).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut legacy_update = flat_job_input("flat-job");
    legacy_update["url"] = json!("https://example.com/should-not-apply");
    legacy_update["targets"] = json!([]);
    let response = request(&app, "PUT", &format!("/v1/jobs/{id}"), Some(legacy_update)).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let read = request(&app, "GET", &format!("/v1/jobs/{id}"), None).await;
    let job = json_body(read).await;
    assert_eq!(job["url"], "https://example.com/updated");
    assert_eq!(job["version"], 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn shared_url_and_schedule_jobs_keep_independent_identity_and_version(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    let mut first_input = flat_job_input("shared-one");
    first_input["url"] = json!("https://example.com/shared");
    first_input["schedule"] = json!("* * * * *");
    let mut second_input = flat_job_input("shared-two");
    second_input["url"] = json!("https://example.com/shared");
    second_input["schedule"] = json!("* * * * *");

    let first_created = request(&app, "POST", "/v1/jobs", Some(first_input.clone())).await;
    assert_eq!(first_created.status(), StatusCode::CREATED);
    let first_id = Uuid::parse_str(json_body(first_created).await["id"].as_str().unwrap()).unwrap();
    let second_created = request(&app, "POST", "/v1/jobs", Some(second_input.clone())).await;
    assert_eq!(second_created.status(), StatusCode::CREATED);
    let second_id =
        Uuid::parse_str(json_body(second_created).await["id"].as_str().unwrap()).unwrap();
    assert_ne!(first_id, second_id);

    let response = request(
        &app,
        "PUT",
        &format!("/v1/jobs/{second_id}"),
        Some(second_input.clone()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let second =
        json_body(request(&app, "GET", &format!("/v1/jobs/{second_id}"), None).await).await;
    assert_eq!(second["version"], 1);
    assert!(second.get("next_run_at").is_none());
    let state_version: i64 = sqlx::query_scalar("SELECT version FROM scheduler_state WHERE id=1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        state_version, 2,
        "no-op update must not bump configuration version"
    );

    let mut edited_first = first_input.clone();
    edited_first["url"] = json!("https://example.com/edited");
    let response = request(
        &app,
        "PUT",
        &format!("/v1/jobs/{first_id}"),
        Some(edited_first),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let first = json_body(request(&app, "GET", &format!("/v1/jobs/{first_id}"), None).await).await;
    assert_eq!(first["version"], 2);
    assert_eq!(first["url"], "https://example.com/edited");
    assert!(first.get("next_run_at").is_none());
    let second =
        json_body(request(&app, "GET", &format!("/v1/jobs/{second_id}"), None).await).await;
    assert_eq!(second["version"], 1);
    assert_eq!(second["url"], "https://example.com/shared");

    let trigger = request(&app, "POST", &format!("/v1/jobs/{first_id}/trigger"), None).await;
    assert_eq!(trigger.status(), StatusCode::ACCEPTED);
    let old_execution_id: Uuid =
        sqlx::query_scalar("SELECT id FROM job_executions WHERE job_id = $1")
            .bind(first_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    let delete = request(&app, "DELETE", &format!("/v1/jobs/{first_id}"), None).await;
    assert_eq!(delete.status(), StatusCode::NO_CONTENT);
    let missing = request(&app, "GET", &format!("/v1/jobs/{first_id}"), None).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    let replacement = request(&app, "POST", "/v1/jobs", Some(first_input)).await;
    assert_eq!(replacement.status(), StatusCode::CREATED);
    let replacement_id =
        Uuid::parse_str(json_body(replacement).await["id"].as_str().unwrap()).unwrap();
    assert_ne!(replacement_id, first_id);
    let replacement_history = json_body(
        request(
            &app,
            "GET",
            &format!("/v1/jobs/{replacement_id}/executions"),
            None,
        )
        .await,
    )
    .await;
    assert_eq!(replacement_history["items"], json!([]));
    let old_owner: Uuid = sqlx::query_scalar("SELECT job_id FROM job_executions WHERE id = $1")
        .bind(old_execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(old_owner, first_id);
}

#[sqlx::test(migrations = "./migrations")]
async fn job_list_uses_offset_pagination_and_lightweight_items(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    let response = request(&app, "GET", "/v1/jobs", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = json_body(response).await;
    assert_eq!(page["items"], json!([]));
    assert_eq!(page["limit"], 25);
    assert_eq!(page["offset"], 0);
    assert_eq!(page["has_more"], false);
    assert!(page.get("total").is_none());
    assert!(page.get("page_size").is_none());

    let unauthorized = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/jobs")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let base = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let job_a = Uuid::from_u128(1);
    let job_b = Uuid::from_u128(2);
    let job_c = Uuid::from_u128(3);
    let job_d = Uuid::from_u128(4);
    let job_deleted = Uuid::from_u128(5);
    for (id, name, enabled, created, deleted) in [
        (
            job_a,
            "page-a",
            true,
            base + chrono::Duration::seconds(5),
            None,
        ),
        (
            job_b,
            "page-b",
            false,
            base + chrono::Duration::seconds(5),
            None,
        ),
        (
            job_c,
            "page-c",
            true,
            base + chrono::Duration::seconds(4),
            None,
        ),
        (
            job_d,
            "page-d",
            true,
            base + chrono::Duration::seconds(4),
            None,
        ),
        (
            job_deleted,
            "page-deleted",
            true,
            base + chrono::Duration::seconds(9),
            Some(base + chrono::Duration::seconds(10)),
        ),
    ] {
        sqlx::query(
            "INSERT INTO jobs (
                 id, name, schedule, timezone, enabled, url, headers, query_params, body,
                 timeout_seconds, max_attempts, retry_backoff_seconds, version,
                 created_at, deleted_at
             ) VALUES (
                 $1, $2, '0 0 1 1 *', 'UTC', $3, 'https://example.com/secret',
                 '{\"x-secret\":\"list-must-omit\"}', '{\"secret\":\"list-must-omit\"}',
                 '{\"secret\":\"list-must-omit\"}', 17, 3, 11, 1, $4, $5
             )",
        )
        .bind(id)
        .bind(name)
        .bind(enabled)
        .bind(created)
        .bind(deleted)
        .execute(&pool)
        .await
        .unwrap();
    }

    let expected_order = [job_b, job_a, job_d, job_c];
    for (limit, offset, expected, has_more) in [
        (2, 0, vec![job_b, job_a], true),
        (2, 2, vec![job_d, job_c], false),
        (4, 0, expected_order.to_vec(), false),
        (2, 3, vec![job_c], false),
        (2, 10, vec![], false),
    ] {
        let response = request(
            &app,
            "GET",
            &format!("/v1/jobs?limit={limit}&offset={offset}"),
            None,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let page = json_body(response).await;
        assert_eq!(page["limit"], limit);
        assert_eq!(page["offset"], offset);
        assert_eq!(page["has_more"], has_more);
        assert!(page.get("total").is_none());
        assert!(page.get("page_size").is_none());
        let items = page["items"].as_array().unwrap();
        let ids: Vec<Uuid> = items
            .iter()
            .map(|item| Uuid::parse_str(item["id"].as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(ids, expected);

        for item in items {
            assert!(item.get("headers").is_none());
            assert!(item.get("query_params").is_none());
            assert!(item.get("body").is_none());
            assert_eq!(item["schedule"], "0 0 1 1 *");
            assert_eq!(item["resolved_schedule"], "0 0 1 1 *");
            assert!(item.get("next_run_at").is_none());
            assert_eq!(item["timezone"], "UTC");
            assert_eq!(item["url"], "https://example.com/secret");
            assert_eq!(item["timeout_seconds"], 17);
            assert_eq!(item["max_attempts"], 3);
            assert_eq!(item["retry_backoff_seconds"], 11);
            assert!(item.get("created_at").is_none());
            assert!(item.get("updated_at").is_none());
        }
    }

    for query in [
        "limit=0",
        "limit=101",
        "offset=-1",
        "limit=abc",
        "offset=abc",
    ] {
        let response = request(&app, "GET", &format!("/v1/jobs?{query}"), None).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
    }

    let detail = request(&app, "GET", &format!("/v1/jobs/{job_a}"), None).await;
    assert_eq!(detail.status(), StatusCode::OK);
    let job = json_body(detail).await;
    assert_eq!(job["resolved_schedule"], "0 0 1 1 *");
    assert!(job.get("next_run_at").is_none());
    assert_eq!(job["headers"]["x-secret"], "list-must-omit");
    assert_eq!(job["query_params"]["secret"], "list-must-omit");
    assert_eq!(job["body"]["secret"], "list-must-omit");
}

#[sqlx::test(migrations = "./migrations")]
async fn bulk_dispatch_reaches_all_active_jobs_beyond_the_first_page(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    for index in 0..31u128 {
        let name = format!("bulk-page-{index:02}");
        let enabled = index != 30;
        sqlx::query(
            "INSERT INTO jobs (id, name, schedule, timezone, enabled, url)
             VALUES ($1, $2, '0 0 1 1 *', 'UTC', $3, 'https://example.com/run')",
        )
        .bind(Uuid::from_u128(100 + index))
        .bind(name)
        .bind(enabled)
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO jobs (id, name, schedule, timezone, url, deleted_at)
         VALUES ($1, 'bulk-page-deleted', '0 0 1 1 *', 'UTC',
                 'https://example.com/run', now())",
    )
    .bind(Uuid::from_u128(999))
    .execute(&pool)
    .await
    .unwrap();

    let response = request(&app, "POST", "/v1/jobs/trigger-all", None).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let counts = json_body(response).await;
    assert_eq!(
        counts,
        json!({"jobs_triggered": 30, "executions_queued": 30})
    );
    let manual: i64 =
        sqlx::query_scalar("SELECT count(*) FROM job_executions WHERE trigger_kind='manual'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(manual, 30);

    let first = json_body(request(&app, "GET", "/v1/jobs?limit=25", None).await).await;
    assert_eq!(first["items"].as_array().unwrap().len(), 25);
    assert_eq!(first["has_more"], true);
    let second = json_body(request(&app, "GET", "/v1/jobs?limit=25&offset=25", None).await).await;
    assert_eq!(second["items"].as_array().unwrap().len(), 6);
    assert_eq!(second["has_more"], false);
}

#[sqlx::test(migrations = "./migrations")]
async fn six_field_and_placeholder_schedules_resolve_and_stay_stable_across_rename(pool: PgPool) {
    let app = api::router(pool.clone(), API_KEY.into());
    let mut create = flat_job_input("placeholder-five");
    create["schedule"] = json!("H H * * *");
    let response = request(&app, "POST", "/v1/jobs", Some(create.clone())).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let id = Uuid::parse_str(json_body(response).await["id"].as_str().unwrap()).unwrap();
    let uri = format!("/v1/jobs/{id}");

    let detail = json_body(request(&app, "GET", &uri, None).await).await;
    assert_eq!(detail["schedule"], "H H * * *");
    let resolved = detail["resolved_schedule"].as_str().unwrap();
    let parts: Vec<&str> = resolved.split_whitespace().collect();
    assert_eq!(parts.len(), 5);
    assert!(parts[0].parse::<u8>().unwrap() < 60);
    assert!(parts[1].parse::<u8>().unwrap() < 24);
    assert_eq!(&parts[2..], ["*", "*", "*"]);

    let mut renamed = create.clone();
    renamed["name"] = json!("placeholder-renamed");
    let response = request(&app, "PUT", &uri, Some(renamed)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let renamed_detail = json_body(request(&app, "GET", &uri, None).await).await;
    assert_eq!(renamed_detail["resolved_schedule"], resolved);
    let list = json_body(request(&app, "GET", "/v1/jobs", None).await).await;
    assert_eq!(list["items"][0]["resolved_schedule"], resolved);
    assert_eq!(list["items"][0]["schedule"], "H H * * *");

    let mut six = flat_job_input("placeholder-six");
    six["schedule"] = json!("H H H * * *");
    let response = request(&app, "POST", "/v1/jobs", Some(six)).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let six_id = Uuid::parse_str(json_body(response).await["id"].as_str().unwrap()).unwrap();
    let six_detail =
        json_body(request(&app, "GET", &format!("/v1/jobs/{six_id}"), None).await).await;
    let six_parts: Vec<&str> = six_detail["resolved_schedule"]
        .as_str()
        .unwrap()
        .split_whitespace()
        .collect();
    assert_eq!(six_parts.len(), 6);
    assert!(six_parts[0].parse::<u8>().unwrap() < 60);
    assert!(six_parts[1].parse::<u8>().unwrap() < 60);
    assert!(six_parts[2].parse::<u8>().unwrap() < 24);
    assert_eq!(&six_parts[3..], ["*", "*", "*"]);

    let mut six_seconds = flat_job_input("six-field-seconds");
    six_seconds["schedule"] = json!("*/5 * * * * *");
    let response = request(&app, "POST", "/v1/jobs", Some(six_seconds)).await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let invalid = [
        "H/5 * * * *",
        "1,H * * * *",
        "H-H * * * *",
        "h * * * *",
        "0 0 0 H * *",
        "0 0 0 * H *",
        "0 0 0 * * H",
    ];
    for (index, schedule) in invalid.into_iter().enumerate() {
        let mut input = flat_job_input(&format!("invalid-placeholder-{index}"));
        input["schedule"] = json!(schedule);
        let response = request(&app, "POST", "/v1/jobs", Some(input)).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "schedule {schedule}"
        );
    }
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(jobs, 3);
}
