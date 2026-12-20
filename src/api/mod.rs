use axum::{
    Json, Router,
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use opentelemetry::{global, propagation::Extractor};
use sqlx::PgPool;
use std::time::Instant;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use utoipa::OpenApi;
use utoipa_axum::{router::OpenApiRouter, routes};
use utoipa_swagger_ui::SwaggerUi;

mod executions;
mod jobs;
mod openapi;
mod schemas;

use openapi::ApiDoc;
use schemas::{SchedulerNode, SchedulerNodeList};

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    api_key: String,
    draining: Arc<AtomicBool>,
}

#[derive(Clone)]
struct RequestDrain {
    shutdown: tokio::sync::watch::Receiver<bool>,
    timeout: Duration,
}

pub fn router(pool: PgPool, api_key: String) -> Router {
    router_with_draining(pool, api_key, Arc::new(AtomicBool::new(false)))
}

pub fn router_with_draining(pool: PgPool, api_key: String, draining: Arc<AtomicBool>) -> Router {
    let (_shutdown, receiver) = tokio::sync::watch::channel(false);

    router_with_lifecycle(pool, api_key, draining, receiver, Duration::from_secs(30))
}

pub fn router_with_lifecycle(
    pool: PgPool,
    api_key: String,
    draining: Arc<AtomicBool>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    request_drain_timeout: Duration,
) -> Router {
    let state = AppState {
        pool,
        api_key,
        draining,
    };

    let (router, api) = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(hello))
        .routes(routes!(liveness))
        .routes(routes!(readiness))
        .routes(routes!(list_scheduler_nodes))
        .routes(routes!(jobs::create_job, jobs::list_jobs))
        .routes(routes!(executions::trigger_all_jobs))
        .routes(routes!(executions::trigger_job))
        .routes(routes!(executions::list_executions))
        .routes(routes!(executions::get_execution))
        .routes(routes!(jobs::get_job, jobs::update_job, jobs::delete_job))
        .split_for_parts();

    router
        .merge(SwaggerUi::new("/docs").url("/openapi.json", api))
        .layer(middleware::from_fn_with_state(
            RequestDrain {
                shutdown,
                timeout: request_drain_timeout,
            },
            trace_request,
        ))
        .with_state(state)
}

struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|key| key.as_str()).collect()
    }
}

async fn trace_request(
    State(drain): State<RequestDrain>,
    request: Request,
    next: Next,
) -> Response {
    let parent = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });

    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or("unmatched")
        .to_owned();
    let method = request.method().as_str().to_owned();

    let span = tracing::info_span!(
        "http.server.request",
        otel.kind = "server",
        http.request.method = %method,
        http.route = %route,
        http.response.status_code = tracing::field::Empty,
    );

    if let Err(error) = span.set_parent(parent) {
        tracing::debug!(%error, "Ignoring invalid incoming trace context");
    }

    let started = Instant::now();
    let response_future = next.run(request).instrument(span.clone());
    tokio::pin!(response_future);
    let mut shutdown = drain.shutdown;

    let response = tokio::select! {
        response = &mut response_future => response,
        changed = shutdown.changed() => {
            if changed.is_ok() && *shutdown.borrow() {
                match tokio::time::timeout(drain.timeout, &mut response_future).await {
                    Ok(response) => response,
                    Err(_) => {
                        tracing::warn!("Request exceeded the shutdown drain deadline");
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            } else {
                response_future.await
            }
        }
    };

    let status = response.status().as_u16();
    span.record("http.response.status_code", status);
    crate::metrics::request(status, started.elapsed().as_secs_f64());
    response
}

fn authorize(headers: &HeaderMap, state: &AppState) -> Result<(), StatusCode> {
    let supplied = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok());

    if supplied == Some(state.api_key.as_str()) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

fn internal(error: impl std::fmt::Display) -> (StatusCode, String) {
    tracing::error!(%error,"API operation failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal server error".into(),
    )
}

#[utoipa::path(
    get,
    path = "/",
    tag = "Health",
    responses((status = 200, description = "Service greeting", body = String, content_type = "text/plain"))
)]
async fn hello() -> &'static str {
    "hello"
}

#[utoipa::path(
    get,
    path = "/health/live",
    tag = "Health",
    responses((status = 200, description = "Service is live", body = String, content_type = "text/plain"))
)]
async fn liveness() -> &'static str {
    "ok"
}

#[utoipa::path(
    get,
    path = "/health/ready",
    tag = "Health",
    responses(
        (status = 200, description = "Service is ready", body = String, content_type = "text/plain"),
        (status = 503, description = "Database unavailable or service draining")
    )
)]
async fn readiness(State(state): State<AppState>) -> Result<&'static str, StatusCode> {
    if state.draining.load(Ordering::Acquire) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    sqlx::query("SELECT 1")
        .execute(&state.pool)
        .await
        .map(|_| "ready")
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

#[utoipa::path(
    get,
    path = "/v1/nodes",
    tag = "Health",
    summary = "List nodes with valid PostgreSQL membership leases and current roles",
    security(("api_key" = [])),
    responses(
        (status = 200, description = "Nodes whose membership leases are valid at query time, with role master or worker", body = SchedulerNodeList),
        (status = 401, description = "Missing or invalid API key", body = String, content_type = "text/plain"),
        (status = 500, description = "Database query failed", body = String, content_type = "text/plain")
    )
)]
async fn list_scheduler_nodes(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<SchedulerNodeList>, (StatusCode, String)> {
    authorize(&headers, &state)
        .map_err(|status| (status, "missing or invalid x-api-key".into()))?;

    let nodes: Vec<crate::db::membership::SchedulerNode> =
        crate::db::membership::live_scheduler_nodes(&state.pool, Duration::from_secs(1))
            .await
            .map_err(internal)?;
    let nodes: Vec<SchedulerNode> = nodes
        .into_iter()
        .map(|node| SchedulerNode {
            id: node.id,
            hostname: node.hostname,
            ip_address: node.ip_address,
            http_port: node.http_port,
            started_at: node.started_at,
            lease_until: node.lease_until,
            role: node.role,
        })
        .collect();

    Ok(Json(SchedulerNodeList {
        count: nodes.len(),
        items: nodes,
    }))
}
