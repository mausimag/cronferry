use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use cronferry::api;
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;

const API_KEY: &str = "integration-test-key-at-least-32-characters";

#[sqlx::test(migrations = "./migrations")]
async fn typed_job_responses_preserve_the_existing_json_contract(pool: sqlx::PgPool) {
    let app = api::router(pool, API_KEY.into());
    let input = serde_json::json!({
        "name": "openapi-test",
        "schedule": "* * * * *",
        "url": "https://example.com",
        "method": "GET"
    });

    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/jobs")
                .header("x-api-key", API_KEY)
                .header("content-type", "application/json")
                .body(Body::from(input.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(created.status(), StatusCode::CREATED);
    let body = to_bytes(created.into_body(), 64 * 1024).await.unwrap();
    let created: Value = serde_json::from_slice(&body).unwrap();
    let id = created["id"].as_str().unwrap();
    let uri = format!("/v1/jobs/{id}");

    for route in ["/v1/jobs", uri.as_str()] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(route)
                    .header("x-api-key", API_KEY)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let job = if route == "/v1/jobs" {
            assert_eq!(body["limit"], 25);
            assert_eq!(body["offset"], 0);
            assert_eq!(body["has_more"], false);
            assert!(body.get("total").is_none());
            let items = body["items"].as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert!(items[0].get("headers").is_none());
            assert!(items[0].get("query_params").is_none());
            assert!(items[0].get("body").is_none());
            &items[0]
        } else {
            &body
        };

        assert_eq!(job["id"], id);
        assert_eq!(job["name"], "openapi-test");
        assert_eq!(job["timezone"], "UTC");
        assert_eq!(job["enabled"], true);
        assert_eq!(job["version"], 1);
        assert_eq!(job["resolved_schedule"], "* * * * *");
        assert!(job.get("next_run_at").is_none());
        assert!(job.get("description").is_some());
        assert!(job.get("owner").is_some());
        assert!(job.get("job").is_none(), "summary must be flattened");

        assert_eq!(job["url"], "https://example.com");
        assert_eq!(job["method"], "GET");
        assert_eq!(job["timeout_seconds"], 30);
        assert_eq!(job["max_attempts"], 1);
        assert!(job.get("targets").is_none());
    }
}

#[tokio::test]
async fn openapi_describes_all_routes_and_admin_authentication() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgresql://cronferry:cronferry@127.0.0.1/cronferry")
        .unwrap();
    let app = api::router(pool, API_KEY.into());

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let spec: Value = serde_json::from_slice(&body).unwrap();

    assert!(spec["openapi"].as_str().unwrap().starts_with("3.1"));
    assert_eq!(spec["info"]["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        spec["components"]["securitySchemes"]["api_key"]["type"],
        "apiKey"
    );
    assert_eq!(
        spec["components"]["securitySchemes"]["api_key"]["in"],
        "header"
    );
    assert_eq!(
        spec["components"]["securitySchemes"]["api_key"]["name"],
        "x-api-key"
    );

    let operations = [
        ("/", "get", false),
        ("/health/live", "get", false),
        ("/health/ready", "get", false),
        ("/v1/nodes", "get", true),
        ("/v1/jobs", "get", true),
        ("/v1/jobs", "post", true),
        ("/v1/jobs/{id}", "get", true),
        ("/v1/jobs/{id}", "put", true),
        ("/v1/jobs/{id}", "delete", true),
        ("/v1/jobs/{id}/trigger", "post", true),
        ("/v1/jobs/trigger-all", "post", true),
        ("/v1/jobs/{id}/executions", "get", true),
        ("/v1/executions/{id}", "get", true),
    ];

    for (path, method, authenticated) in operations {
        let operation = &spec["paths"][path][method];
        assert!(operation.is_object(), "missing {method} {path}");

        if authenticated {
            assert_eq!(operation["security"], serde_json::json!([{"api_key": []}]));
            assert!(operation["responses"]["401"].is_object());
        } else {
            assert!(operation.get("security").is_none());
        }
    }

    let schemas = &spec["components"]["schemas"];
    for name in [
        "JobInput",
        "JobSummary",
        "JobListItem",
        "JobPage",
        "ExecutionSummary",
        "ExecutionPage",
        "ExecutionDetails",
        "ExecutionAttempt",
        "TriggerResponse",
    ] {
        assert!(schemas[name].is_object(), "missing schema {name}");
    }

    assert_eq!(
        schemas["JobInput"]["properties"]["method"]["default"],
        "POST"
    );
    let job_properties = &schemas["JobInput"]["properties"];
    assert_eq!(
        job_properties["timeout_seconds"]["minimum"].as_i64(),
        Some(1)
    );
    assert_eq!(
        job_properties["timeout_seconds"]["maximum"].as_i64(),
        Some(3600)
    );
    assert_eq!(job_properties["max_attempts"]["minimum"].as_i64(), Some(1));
    assert_eq!(
        job_properties["retry_backoff_seconds"]["minimum"].as_i64(),
        Some(0)
    );
    assert_eq!(
        job_properties["retry_backoff_seconds"]["maximum"].as_i64(),
        Some(86400)
    );
    assert!(job_properties.get("targets").is_none());
    assert_eq!(
        schemas["JobInput"]["properties"]["timezone"]["default"],
        "UTC"
    );
    assert!(
        schemas["ExecutionSummary"]["properties"]
            .get("request_config")
            .is_none()
    );
    let jobs_operation = &spec["paths"]["/v1/jobs"]["get"];
    let parameters = jobs_operation["parameters"].as_array().unwrap();
    for name in ["limit", "offset"] {
        assert!(
            parameters
                .iter()
                .any(|parameter| parameter["name"] == name && parameter["in"] == "query")
        );
    }
    assert_eq!(
        jobs_operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/JobPage"
    );
    assert!(schemas["JobPage"]["properties"].get("total").is_none());
    for schema in ["JobSummary", "JobListItem"] {
        assert!(
            schemas[schema]["properties"]
                .get("resolved_schedule")
                .is_some(),
            "{schema} must expose resolved_schedule"
        );
        assert!(
            schemas[schema]["properties"].get("next_run_at").is_none(),
            "{schema} must not expose next_run_at"
        );
    }
    assert_eq!(
        schemas["SchedulerNode"]["properties"]["role"]["type"],
        "string"
    );
    for omitted in ["headers", "query_params", "body"] {
        assert!(
            schemas["JobListItem"]["properties"].get(omitted).is_none(),
            "job list item must omit {omitted}"
        );
        assert!(schemas["JobSummary"]["properties"].get(omitted).is_some());
    }
    let history_operation = &spec["paths"]["/v1/jobs/{id}/executions"]["get"];
    let parameters = history_operation["parameters"].as_array().unwrap();
    for name in ["limit", "offset"] {
        assert!(
            parameters
                .iter()
                .any(|parameter| parameter["name"] == name && parameter["in"] == "query")
        );
    }
    assert_eq!(
        history_operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ExecutionPage"
    );
    assert!(
        schemas["ExecutionPage"]["properties"]
            .get("total")
            .is_none()
    );
    assert!(
        schemas["ExecutionSummary"]["properties"]
            .get("response_body")
            .is_none()
    );
    assert!(!String::from_utf8_lossy(&body).contains(API_KEY));

    // Check all local component references, including flattened response schemas.
    fn check_refs(value: &Value, spec: &Value) {
        match value {
            Value::Object(map) => {
                if let Some(reference) = map.get("$ref").and_then(Value::as_str)
                    && let Some(pointer) = reference.strip_prefix('#')
                {
                    assert!(
                        spec.pointer(pointer).is_some(),
                        "unresolved reference {reference}"
                    );
                }

                for value in map.values() {
                    check_refs(value, spec);
                }
            }
            Value::Array(items) => {
                for value in items {
                    check_refs(value, spec);
                }
            }
            _ => {}
        }
    }

    check_refs(&spec, &spec);

    let docs = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/docs/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(docs.status(), StatusCode::OK);
    let body = to_bytes(docs.into_body(), 1024 * 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("Swagger UI"));

    let asset = app
        .oneshot(
            Request::builder()
                .uri("/docs/swagger-ui.css")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(asset.status(), StatusCode::OK);
}
