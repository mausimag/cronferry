use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    error::Error,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Path, Query, Request, State},
    http::{HeaderMap, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;

const MAX_EVENTS: usize = 1000;
const MAX_KEYS: usize = 1000;
const MAX_IN_FLIGHT: usize = 256;
const MAX_WAITERS: usize = 64;
const MAX_HOLD_SECONDS: u64 = 60;
const MAX_DELAY_SECONDS: u64 = 3600;
const MAX_FAIL_FIRST: u32 = 1000;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_KEY_LEN: usize = 128;
const MAX_ID_LEN: usize = 64;

#[derive(Clone)]
struct AppState {
    inner: Arc<Mutex<Inner>>,
}

impl AppState {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[derive(Default)]
struct Inner {
    events: VecDeque<RequestEvent>,
    next_sequence: u64,
    arrivals: u64,
    in_flight: usize,
    repeated_requests: u64,
    completed_status_counts: BTreeMap<u16, u64>,
    keys: HashMap<String, KeyState>,
    waiters: HashMap<String, Waiter>,
}

struct KeyState {
    attempts: u32,
    last_seen: u64,
}

struct Waiter {
    event_sequence: u64,
    release: oneshot::Sender<()>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    InFlight,
    Completed,
    Cancelled,
}

#[derive(Clone, Serialize)]
struct RequestEvent {
    sequence: u64,
    method: String,
    path: String,
    key: Option<String>,
    attempt: Option<u32>,
    outcome: Outcome,
    status: Option<u16>,
    started_at_ms: u64,
    elapsed_ms: Option<u64>,
}

struct Registered {
    sequence: u64,
    attempt: Option<u32>,
}

enum HoldStartError {
    Duplicate,
    Capacity,
}

impl Inner {
    fn register(
        &mut self,
        method: &str,
        path: String,
        key: Option<String>,
        started_at_ms: u64,
    ) -> Option<Registered> {
        if self.in_flight >= MAX_IN_FLIGHT {
            return None;
        }

        self.next_sequence += 1;
        let sequence = self.next_sequence;
        let attempt = key.as_ref().map(|key| self.record_key_use(key, sequence));

        self.arrivals += 1;
        self.in_flight += 1;
        self.evict_event_slot();

        self.events.push_back(RequestEvent {
            sequence,
            method: method.to_owned(),
            path,
            key,
            attempt,
            outcome: Outcome::InFlight,
            status: None,
            started_at_ms,
            elapsed_ms: None,
        });

        Some(Registered { sequence, attempt })
    }

    fn register_hold(
        &mut self,
        method: &str,
        path: String,
        key: Option<String>,
        id: &str,
        started_at_ms: u64,
    ) -> Result<(Registered, oneshot::Receiver<()>), HoldStartError> {
        if self.waiters.contains_key(id) {
            return Err(HoldStartError::Duplicate);
        }

        if self.waiters.len() >= MAX_WAITERS {
            return Err(HoldStartError::Capacity);
        }

        let registered = self
            .register(method, path, key, started_at_ms)
            .ok_or(HoldStartError::Capacity)?;

        let (release, receiver) = oneshot::channel();
        self.waiters.insert(
            id.to_owned(),
            Waiter {
                event_sequence: registered.sequence,
                release,
            },
        );

        Ok((registered, receiver))
    }

    fn record_key_use(&mut self, key: &str, sequence: u64) -> u32 {
        if let Some(state) = self.keys.get_mut(key) {
            state.attempts = state.attempts.saturating_add(1);
            state.last_seen = sequence;
            self.repeated_requests += 1;
            return state.attempts;
        }

        if self.keys.len() >= MAX_KEYS
            && let Some(oldest) = self
                .keys
                .iter()
                .min_by_key(|(_, state)| state.last_seen)
                .map(|(key, _)| key.clone())
        {
            self.keys.remove(&oldest);
        }

        self.keys.insert(
            key.to_owned(),
            KeyState {
                attempts: 1,
                last_seen: sequence,
            },
        );

        1
    }

    fn evict_event_slot(&mut self) {
        while self.events.len() >= MAX_EVENTS {
            let Some(index) = self
                .events
                .iter()
                .position(|event| event.outcome != Outcome::InFlight)
            else {
                break;
            };

            self.events.remove(index);
        }
    }

    fn finish_event(&mut self, sequence: u64, status: u16, elapsed_ms: u64) -> bool {
        let Some(event) = self
            .events
            .iter_mut()
            .find(|event| event.sequence == sequence)
        else {
            return false;
        };

        if event.outcome != Outcome::InFlight {
            return false;
        }

        event.outcome = Outcome::Completed;
        event.status = Some(status);
        event.elapsed_ms = Some(elapsed_ms);

        self.in_flight = self.in_flight.saturating_sub(1);
        *self.completed_status_counts.entry(status).or_insert(0) += 1;

        true
    }

    fn cancel_event(&mut self, sequence: u64, elapsed_ms: u64) -> bool {
        let Some(event) = self
            .events
            .iter_mut()
            .find(|event| event.sequence == sequence)
        else {
            return false;
        };

        if event.outcome != Outcome::InFlight {
            return false;
        }

        event.outcome = Outcome::Cancelled;
        event.elapsed_ms = Some(elapsed_ms);

        self.in_flight = self.in_flight.saturating_sub(1);

        true
    }

    fn remove_waiter(&mut self, id: &str, sequence: u64) -> Option<oneshot::Sender<()>> {
        if self
            .waiters
            .get(id)
            .is_some_and(|waiter| waiter.event_sequence == sequence)
        {
            self.waiters.remove(id).map(|waiter| waiter.release)
        } else {
            None
        }
    }
}

struct InFlightGuard {
    state: AppState,
    sequence: u64,
    started: Instant,
    hold_id: Option<String>,
    active: bool,
}

impl InFlightGuard {
    fn new(state: AppState, sequence: u64, started: Instant, hold_id: Option<String>) -> Self {
        Self {
            state,
            sequence,
            started,
            hold_id,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        let elapsed = elapsed_ms(self.started);
        let event = {
            let mut inner = self.state.lock();

            if let Some(id) = &self.hold_id {
                inner.remove_waiter(id, self.sequence);
            }

            if !inner.cancel_event(self.sequence, elapsed) {
                return;
            }

            inner
                .events
                .iter()
                .find(|event| event.sequence == self.sequence)
                .cloned()
        };

        if let Some(event) = event {
            log_event(&event);
        }
    }
}

fn complete_request(guard: &mut InFlightGuard, status: u16) {
    let elapsed = elapsed_ms(guard.started);
    let event = {
        let mut inner = guard.state.lock();
        inner.finish_event(guard.sequence, status, elapsed);

        inner
            .events
            .iter()
            .find(|event| event.sequence == guard.sequence)
            .cloned()
    };

    guard.disarm();

    if let Some(event) = event {
        log_event(&event);
    }
}

fn register(
    state: &AppState,
    method: &str,
    path: String,
    key: Option<String>,
) -> Result<Registered, Response> {
    state
        .lock()
        .register(method, path, key, now_ms())
        .ok_or_else(|| {
            error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many in-flight requests",
            )
        })
}

async fn health() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

async fn status_endpoint(
    State(state): State<AppState>,
    method: Method,
    headers: HeaderMap,
    Path(code): Path<String>,
) -> Response {
    let started = Instant::now();
    let code = match parse_status_code(&code) {
        Ok(code) => code,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let key = match idempotency_key(&headers) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let path = format!("/status/{code}");
    let registered = match register(&state, method.as_str(), path, key) {
        Ok(registered) => registered,
        Err(response) => return response,
    };
    let mut guard = InFlightGuard::new(state, registered.sequence, started, None);
    let response = status_response(code);
    complete_request(&mut guard, code);
    response
}

#[derive(Deserialize)]
struct StatusQuery {
    status: Option<String>,
}

async fn delay_endpoint(
    State(state): State<AppState>,
    method: Method,
    headers: HeaderMap,
    Path(seconds): Path<String>,
    Query(query): Query<StatusQuery>,
) -> Response {
    let started = Instant::now();
    let seconds = match parse_delay_seconds(&seconds) {
        Ok(seconds) => seconds,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let status = match parse_status(query.status.as_deref(), 200) {
        Ok(status) => status,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let key = match idempotency_key(&headers) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let path = format!("/delay/{seconds}");
    let registered = match register(&state, method.as_str(), path, key) {
        Ok(registered) => registered,
        Err(response) => return response,
    };
    let mut guard = InFlightGuard::new(state, registered.sequence, started, None);

    tokio::time::sleep(Duration::from_secs(seconds)).await;

    let response = status_response(status);
    complete_request(&mut guard, status);
    response
}

async fn fail_first_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(n): Path<String>,
    Query(query): Query<StatusQuery>,
) -> Response {
    let started = Instant::now();
    let n = match parse_fail_first(&n) {
        Ok(n) => n,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let failure_status = match parse_failure_status(query.status.as_deref()) {
        Ok(status) => status,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let key = match required_key(&headers) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let path = format!("/fail-first/{n}");
    let registered = match register(&state, "POST", path, Some(key)) {
        Ok(registered) => registered,
        Err(response) => return response,
    };
    let status = if registered.attempt.is_some_and(|attempt| attempt <= n) {
        failure_status
    } else {
        200
    };
    let mut guard = InFlightGuard::new(state, registered.sequence, started, None);
    let response = status_response(status);
    complete_request(&mut guard, status);
    response
}

async fn hold_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let started = Instant::now();

    if !valid_identifier(&id, MAX_ID_LEN) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "hold id must be 1-64 letters, digits, '.', '_' or '-'",
        );
    }

    let key = match idempotency_key(&headers) {
        Ok(key) => key,
        Err(response) => return response,
    };
    let path = format!("/hold/{id}");
    let (registered, receiver) = match state.lock().register_hold("POST", path, key, &id, now_ms())
    {
        Ok(value) => value,
        Err(HoldStartError::Duplicate) => {
            return error_response(StatusCode::CONFLICT, "hold id is already waiting");
        }
        Err(HoldStartError::Capacity) => {
            return error_response(
                StatusCode::TOO_MANY_REQUESTS,
                "too many waiting or in-flight requests",
            );
        }
    };
    let mut guard = InFlightGuard::new(
        state.clone(),
        registered.sequence,
        started,
        Some(id.clone()),
    );

    let (status, body) =
        match tokio::time::timeout(Duration::from_secs(MAX_HOLD_SECONDS), receiver).await {
            Ok(Ok(())) => (200, json!({"id": id, "released": true})),
            Ok(Err(_)) => (500, json!({"error": "hold waiter closed"})),
            Err(_) => {
                let removed = state
                    .lock()
                    .remove_waiter(&id, registered.sequence)
                    .is_some();

                if removed {
                    (408, json!({"error": "hold timed out after 60 seconds"}))
                } else {
                    (200, json!({"id": id, "released": true}))
                }
            }
        };

    complete_request(&mut guard, status);
    json_response(status, body)
}

async fn release_endpoint(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    if !valid_identifier(&id, MAX_ID_LEN) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "hold id must be 1-64 letters, digits, '.', '_' or '-'",
        );
    }

    let release = state
        .lock()
        .waiters
        .remove(&id)
        .map(|waiter| waiter.release);
    let Some(release) = release else {
        return error_response(StatusCode::NOT_FOUND, "no waiting request with that id");
    };

    if release.send(()).is_err() {
        return error_response(StatusCode::NOT_FOUND, "no waiting request with that id");
    }

    (StatusCode::OK, Json(json!({"id": id, "released": true}))).into_response()
}

async fn list_requests(State(state): State<AppState>) -> Json<Vec<RequestEvent>> {
    let events = state.lock().events.iter().cloned().collect();
    Json(events)
}

async fn list_requests_for_key(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Vec<RequestEvent>>, Response> {
    if !valid_key(&key) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "key must be 1-128 letters, digits, '.', '_' or '-'",
        ));
    }

    let events = state
        .lock()
        .events
        .iter()
        .filter(|event| event.key.as_deref() == Some(key.as_str()))
        .cloned()
        .collect();

    Ok(Json(events))
}

async fn stats(State(state): State<AppState>) -> Json<Value> {
    let stats = {
        let inner = state.lock();
        let completed: BTreeMap<String, u64> = inner
            .completed_status_counts
            .iter()
            .map(|(status, count)| (status.to_string(), *count))
            .collect();

        json!({
            "arrivals": inner.arrivals,
            "in_flight": inner.in_flight,
            "unique_keys": inner.keys.len(),
            "repeated_requests": inner.repeated_requests,
            "completed_status_counts": completed,
        })
    };

    Json(stats)
}

async fn clear_requests(State(state): State<AppState>) -> Response {
    let mut inner = state.lock();

    if inner.in_flight > 0 || !inner.waiters.is_empty() {
        return error_response(
            StatusCode::CONFLICT,
            "cannot clear history while delivery is active",
        );
    }

    *inner = Inner::default();
    drop(inner);

    (StatusCode::OK, Json(json!({"cleared": true}))).into_response()
}

async fn limit_body(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();

    if to_bytes(body, MAX_PAYLOAD_BYTES).await.is_err() {
        return error_response(StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds 64 KiB");
    }

    next.run(Request::from_parts(parts, Body::empty())).await
}

async fn not_found() -> Response {
    error_response(StatusCode::NOT_FOUND, "not found")
}

fn app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/status/{code}", get(status_endpoint).post(status_endpoint))
        .route("/delay/{seconds}", get(delay_endpoint).post(delay_endpoint))
        .route("/fail-first/{n}", post(fail_first_endpoint))
        .route("/hold/{id}", post(hold_endpoint))
        .route("/release/{id}", post(release_endpoint))
        .route("/requests", get(list_requests).delete(clear_requests))
        .route("/requests/{key}", get(list_requests_for_key))
        .route("/stats", get(stats))
        .fallback(not_found)
        .layer(middleware::from_fn(limit_body))
        .with_state(state)
}

fn parse_status_code(raw: &str) -> Result<u16, &'static str> {
    let code = raw
        .parse::<u16>()
        .map_err(|_| "status must be an integer")?;

    if !(200..=599).contains(&code) {
        return Err("status must be between 200 and 599");
    }

    Ok(code)
}

fn parse_status(raw: Option<&str>, default: u16) -> Result<u16, &'static str> {
    match raw {
        Some(raw) => parse_status_code(raw),
        None => Ok(default),
    }
}

fn parse_failure_status(raw: Option<&str>) -> Result<u16, &'static str> {
    let status = parse_status(raw, 503)?;

    if !(400..=599).contains(&status) {
        return Err("failure status must be between 400 and 599");
    }

    Ok(status)
}

fn parse_delay_seconds(raw: &str) -> Result<u64, &'static str> {
    let seconds = raw
        .parse::<u64>()
        .map_err(|_| "seconds must be an integer")?;

    if seconds > MAX_DELAY_SECONDS {
        return Err("seconds must be between 0 and 3600");
    }

    Ok(seconds)
}

fn parse_fail_first(raw: &str) -> Result<u32, &'static str> {
    let n = raw.parse::<u32>().map_err(|_| "n must be an integer")?;

    if n > MAX_FAIL_FIRST {
        return Err("n must be between 0 and 1000");
    }

    Ok(n)
}

fn valid_key(key: &str) -> bool {
    valid_identifier(key, MAX_KEY_LEN)
}

fn valid_identifier(value: &str, max_len: usize) -> bool {
    (1..=max_len).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, Response> {
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };

    if values.next().is_some() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "duplicate Idempotency-Key header",
        ));
    }

    let key = value.to_str().map_err(|_| {
        error_response(
            StatusCode::BAD_REQUEST,
            "Idempotency-Key must be visible ASCII",
        )
    })?;

    if !valid_key(key) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "Idempotency-Key must be 1-128 letters, digits, '.', '_' or '-'",
        ));
    }

    Ok(Some(key.to_owned()))
}

fn required_key(headers: &HeaderMap) -> Result<String, Response> {
    idempotency_key(headers)?
        .ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "missing Idempotency-Key header"))
}

fn status_response(code: u16) -> Response {
    json_response(code, json!({"status": code}))
}

fn json_response(code: u16, body: Value) -> Response {
    let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    if matches!(
        status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::NOT_MODIFIED
    ) {
        status.into_response()
    } else {
        (status, Json(body)).into_response()
    }
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"error": message.into()}))).into_response()
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn log_event(event: &RequestEvent) {
    let line = json!({
        "method": event.method,
        "path": event.path,
        "key": event.key,
        "attempt": event.attempt,
        "status": event.status,
        "outcome": event.outcome,
        "elapsed_ms": event.elapsed_ms,
    });

    println!("{line}");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:9090").await?;
    println!(
        "HTTP test server listening on http://{}",
        listener.local_addr()?
    );

    axum::serve(listener, app(AppState::new())).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestServer {
        base: String,
        client: reqwest::Client,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn start_server() -> TestServer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral listener");
        let address = listener.local_addr().expect("listener address");
        let task = tokio::spawn(async move {
            axum::serve(listener, app(AppState::new()))
                .await
                .expect("test server stopped");
        });

        TestServer {
            base: format!("http://{address}"),
            client: reqwest::Client::new(),
            task,
        }
    }

    impl TestServer {
        async fn get(&self, path: &str) -> reqwest::Response {
            self.client
                .get(format!("{}{path}", self.base))
                .send()
                .await
                .expect("GET failed")
        }

        async fn post(&self, path: &str, key: Option<&str>) -> reqwest::Response {
            let mut request = self.client.post(format!("{}{path}", self.base));

            if let Some(key) = key {
                request = request.header("Idempotency-Key", key);
            }

            request.send().await.expect("POST failed")
        }

        async fn stats(&self) -> Value {
            let body = self.get("/stats").await.text().await.expect("stats body");
            serde_json::from_str(&body).expect("stats JSON")
        }

        async fn requests(&self, key: Option<&str>) -> Vec<Value> {
            let path = key.map_or_else(|| "/requests".to_owned(), |key| format!("/requests/{key}"));
            let body = self.get(&path).await.text().await.expect("requests body");
            serde_json::from_str(&body).expect("requests JSON")
        }
    }

    #[tokio::test]
    async fn invalid_input_is_rejected() {
        let server = start_server().await;

        for path in [
            "/status/99",
            "/status/600",
            "/status/abc",
            "/delay/3601",
            "/delay/abc",
            "/delay/1?status=99",
            "/fail-first/abc",
            "/fail-first/1001",
            "/hold/bad%20id",
        ] {
            let response = server.post(path, Some("invalid-test")).await;
            assert_eq!(response.status(), 400, "POST {path}");
        }

        assert_eq!(server.post("/fail-first/2", None).await.status(), 400);
        assert_eq!(
            server
                .post("/fail-first/2?status=200", Some("bad-code"))
                .await
                .status(),
            400
        );
        assert_eq!(
            server
                .post("/fail-first/2?status=700", Some("bad-code"))
                .await
                .status(),
            400
        );

        let oversized = server
            .client
            .post(format!("{}/status/200", server.base))
            .body(vec![b'x'; MAX_PAYLOAD_BYTES + 1])
            .send()
            .await
            .expect("oversized request");
        assert_eq!(oversized.status(), 413);

        let no_content = server.get("/status/204").await;
        assert_eq!(no_content.status(), 204);
        assert!(no_content.bytes().await.expect("empty body").is_empty());

        let first_hold = tokio::spawn({
            let base = server.base.clone();
            let client = server.client.clone();
            async move {
                client
                    .post(format!("{base}/hold/duplicate"))
                    .send()
                    .await
                    .expect("hold request")
                    .status()
                    .as_u16()
            }
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let requests = server.requests(None).await;
            if requests
                .iter()
                .any(|event| event["path"] == "/hold/duplicate")
            {
                break;
            }
            assert!(Instant::now() < deadline, "hold not active");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(
            server
                .post("/hold/duplicate", Some("hold-b"))
                .await
                .status(),
            409
        );
        assert_eq!(server.post("/release/missing", None).await.status(), 404);
        assert_eq!(server.post("/release/duplicate", None).await.status(), 200);
        assert_eq!(server.post("/release/duplicate", None).await.status(), 404);
        assert_eq!(first_hold.await.expect("hold task"), 200);
    }

    #[tokio::test]
    async fn independent_keys_have_independent_counters() {
        let server = start_server().await;

        let first_a = server.post("/fail-first/2", Some("key-a")).await;
        let first_b = server.post("/fail-first/2", Some("key-b")).await;
        let second_a = server.post("/fail-first/2", Some("key-a")).await;
        let second_b = server.post("/fail-first/2", Some("key-b")).await;
        let third_a = server.post("/fail-first/2", Some("key-a")).await;
        let third_b = server.post("/fail-first/2", Some("key-b")).await;

        assert_eq!(first_a.status(), 503);
        assert_eq!(second_a.status(), 503);
        assert_eq!(third_a.status(), 200);
        assert_eq!(first_b.status(), 503);
        assert_eq!(second_b.status(), 503);
        assert_eq!(third_b.status(), 200);

        let stats = server.stats().await;
        assert_eq!(stats["arrivals"], 6);
        assert_eq!(stats["in_flight"], 0);
        assert_eq!(stats["unique_keys"], 2);
        assert_eq!(stats["repeated_requests"], 4);
        assert_eq!(stats["completed_status_counts"]["503"], 4);
        assert_eq!(stats["completed_status_counts"]["200"], 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_retries_are_counted_atomically() {
        let server = start_server().await;
        let base = server.base.clone();
        let client = server.client.clone();
        let mut tasks = Vec::new();

        for _ in 0..8 {
            let base = base.clone();
            let client = client.clone();

            tasks.push(tokio::spawn(async move {
                client
                    .post(format!("{base}/fail-first/3?status=503"))
                    .header("Idempotency-Key", "parallel-key")
                    .send()
                    .await
                    .expect("parallel request")
                    .status()
                    .as_u16()
            }));
        }

        let mut failures = 0;
        let mut successes = 0;

        for task in tasks {
            match task.await.expect("parallel task") {
                503 => failures += 1,
                200 => successes += 1,
                other => panic!("unexpected status {other}"),
            }
        }

        assert_eq!(failures, 3);
        assert_eq!(successes, 5);

        let events = server.requests(Some("parallel-key")).await;
        let attempts: Vec<u64> = events
            .iter()
            .map(|event| event["attempt"].as_u64().expect("attempt number"))
            .collect();
        assert_eq!(attempts, (1..=8).collect::<Vec<_>>());

        let stats = server.stats().await;
        assert_eq!(stats["arrivals"], 8);
        assert_eq!(stats["unique_keys"], 1);
        assert_eq!(stats["repeated_requests"], 7);
        assert_eq!(stats["completed_status_counts"]["503"], 3);
        assert_eq!(stats["completed_status_counts"]["200"], 5);
    }

    #[tokio::test]
    async fn reset_requires_idle_and_clears_counters() {
        let server = start_server().await;

        let first = server.post("/fail-first/1", Some("reset-key")).await;
        assert_eq!(first.status(), 503);

        let second = server.post("/fail-first/1", Some("reset-key")).await;
        assert_eq!(second.status(), 200);

        let clear = server
            .client
            .delete(format!("{}/requests", server.base))
            .send()
            .await
            .expect("clear request");
        assert_eq!(clear.status(), 200);

        let stats = server.stats().await;
        assert_eq!(stats["arrivals"], 0);
        assert_eq!(stats["unique_keys"], 0);
        assert_eq!(stats["repeated_requests"], 0);
        assert_eq!(stats["completed_status_counts"], json!({}));
        assert!(server.requests(None).await.is_empty());

        let after_reset = server.post("/fail-first/1", Some("reset-key")).await;
        assert_eq!(after_reset.status(), 503);

        let clear_with_active = tokio::spawn({
            let base = server.base.clone();
            let client = server.client.clone();
            async move {
                client
                    .post(format!("{base}/hold/active-reset"))
                    .header("Idempotency-Key", "active-reset")
                    .send()
                    .await
                    .expect("hold request")
            }
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let requests = server.requests(Some("active-reset")).await;
            if requests.iter().any(|event| event["outcome"] == "in_flight") {
                break;
            }
            assert!(Instant::now() < deadline, "hold did not become active");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let rejected = server
            .client
            .delete(format!("{}/requests", server.base))
            .send()
            .await
            .expect("clear during hold");
        assert_eq!(rejected.status(), 409);

        assert_eq!(
            server.post("/release/active-reset", None).await.status(),
            200
        );
        let held = clear_with_active.await.expect("hold task");
        assert_eq!(held.status(), 200);

        let cleared = server
            .client
            .delete(format!("{}/requests", server.base))
            .send()
            .await
            .expect("clear after hold");
        assert_eq!(cleared.status(), 200);
    }

    #[tokio::test]
    async fn cancelled_hold_is_removed() {
        let server = start_server().await;
        let request = server
            .client
            .post(format!("{}/hold/cancel-me", server.base))
            .header("Idempotency-Key", "cancel-me");

        let result = tokio::time::timeout(Duration::from_millis(150), request.send()).await;
        assert!(result.is_err(), "hold should outlive this timeout");

        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let events = server.requests(Some("cancel-me")).await;
            let event = events
                .iter()
                .find(|event| event["path"] == "/hold/cancel-me")
                .expect("hold event recorded");
            if event["outcome"] == "cancelled" {
                assert_eq!(event["status"], Value::Null);
                break;
            }
            assert!(Instant::now() < deadline, "cancellation not recorded");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(server.stats().await["in_flight"], 0);
        assert_eq!(server.post("/release/cancel-me", None).await.status(), 404);

        let retry = tokio::spawn({
            let base = server.base.clone();
            let client = server.client.clone();
            async move {
                client
                    .post(format!("{base}/hold/cancel-me"))
                    .header("Idempotency-Key", "cancel-me")
                    .send()
                    .await
                    .expect("second hold")
                    .status()
                    .as_u16()
            }
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let events = server.requests(Some("cancel-me")).await;
            if events
                .iter()
                .any(|event| event["path"] == "/hold/cancel-me" && event["outcome"] == "in_flight")
            {
                break;
            }
            assert!(Instant::now() < deadline, "second hold not active");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(server.post("/release/cancel-me", None).await.status(), 200);
        assert_eq!(server.post("/release/cancel-me", None).await.status(), 404);
        assert_eq!(retry.await.expect("retry task"), 200);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn controls_remain_responsive_while_delivery_is_held() {
        let server = start_server().await;
        let base = server.base.clone();
        let client = server.client.clone();
        let held = tokio::spawn(async move {
            client
                .post(format!("{base}/hold/responsive"))
                .header("Idempotency-Key", "responsive")
                .send()
                .await
                .expect("held request")
                .status()
                .as_u16()
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let events = server.requests(Some("responsive")).await;
            if events.iter().any(|event| event["outcome"] == "in_flight") {
                break;
            }
            assert!(Instant::now() < deadline, "hold not active");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let health = tokio::time::timeout(Duration::from_millis(500), server.get("/health")).await;
        assert!(health.is_ok(), "health control blocked");
        assert_eq!(health.expect("health timeout").status(), 200);

        let stats = tokio::time::timeout(Duration::from_millis(500), server.stats()).await;
        assert!(stats.is_ok(), "stats control blocked");
        assert_eq!(stats.expect("stats timeout")["in_flight"], 1);

        let requests = tokio::time::timeout(
            Duration::from_millis(500),
            server.requests(Some("responsive")),
        )
        .await;
        assert!(requests.is_ok(), "requests control blocked");
        assert!(
            requests
                .expect("requests timeout")
                .iter()
                .any(|event| event["outcome"] == "in_flight")
        );

        let delayed = tokio::spawn({
            let base = server.base.clone();
            let client = server.client.clone();
            async move {
                client
                    .post(format!("{base}/delay/1?status=201"))
                    .send()
                    .await
                    .expect("delay request")
                    .status()
                    .as_u16()
            }
        });

        let immediate = tokio::time::timeout(
            Duration::from_millis(500),
            server.post("/status/200", Some("immediate")),
        )
        .await;
        assert!(immediate.is_ok(), "immediate status blocked");
        assert_eq!(immediate.expect("status timeout").status(), 200);

        assert_eq!(server.post("/release/responsive", None).await.status(), 200);
        assert_eq!(held.await.expect("held task"), 200);
        assert_eq!(delayed.await.expect("delay task"), 201);
    }
}
