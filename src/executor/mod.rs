use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use crate::config::ExecutorConfig;
use crate::validation::{
    MAX_RETRY_BACKOFF_SECONDS, MAX_TIMEOUT_SECONDS, MIN_RETRY_BACKOFF_SECONDS, MIN_TIMEOUT_SECONDS,
};
use serde_json::Value;
use sqlx::{PgPool, Row, types::Uuid};
use tokio::{sync::watch, task::JoinSet};
use tracing::{error, instrument, warn};

const MAX_RESPONSE_DRAIN_BYTES: usize = 64 * 1024;
const RESPONSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

struct CachedClient {
    host: String,
    addresses: Vec<SocketAddr>,
    client: reqwest::Client,
}

struct ExecutorRuntime {
    config: ExecutorConfig,
    clients: Mutex<VecDeque<CachedClient>>,
}

impl ExecutorRuntime {
    fn new(config: ExecutorConfig) -> Self {
        Self {
            config,
            clients: Mutex::new(VecDeque::new()),
        }
    }
}

fn http_client(
    runtime: &ExecutorRuntime,
    host: &str,
    addresses: &[SocketAddr],
) -> Result<reqwest::Client, &'static str> {
    let mut cache = runtime.clients.lock().map_err(|_| "client_error")?;

    if let Some(index) = cache
        .iter()
        .position(|entry| entry.host == host && entry.addresses == addresses)
    {
        let entry = cache.remove(index).ok_or("client_error")?;
        let client = entry.client.clone();
        cache.push_back(entry);
        return Ok(client);
    }

    let client = reqwest::Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(runtime.config.http_pool_max_idle_per_host)
        .pool_idle_timeout(runtime.config.http_pool_idle_timeout)
        .resolve_to_addrs(host, addresses)
        .build()
        .map_err(|_| "client_error")?;

    if cache.len() == runtime.config.http_client_cache_size {
        cache.pop_front();
    }

    cache.push_back(CachedClient {
        host: host.to_owned(),
        addresses: addresses.to_vec(),
        client: client.clone(),
    });

    Ok(client)
}

struct Claim {
    id: Uuid,
    token: Uuid,
    attempt: i32,
    config: Value,
}

async fn claim(
    pool: &PgPool,
    worker: Uuid,
    lease_seconds: i64,
) -> Result<Option<Claim>, sqlx::Error> {
    let token = Uuid::new_v4();

    let row = sqlx::query(
        "WITH candidate AS (
             SELECT id
             FROM job_executions
             WHERE status IN ('pending', 'retry_pending')
               AND COALESCE(next_attempt_at, scheduled_at) <= now()
               AND request_config IS NOT NULL
             ORDER BY COALESCE(next_attempt_at, scheduled_at), id
             FOR UPDATE SKIP LOCKED
             LIMIT 1
         )
         UPDATE job_executions e
         SET status = 'running', worker_id = $1, claim_token = $2,
             attempt = e.attempt + 1, started_at = now(), heartbeat_at = now(),
             lease_until = now() + ($3 * interval '1 second'),
             http_status_code = NULL, duration_ms = NULL, error_code = NULL,
             error_message = NULL, termination_reason = NULL, finished_at = NULL,
             next_attempt_at = NULL
         FROM candidate
         WHERE e.id = candidate.id
         RETURNING e.id, e.attempt, e.request_config",
    )
    .bind(worker)
    .bind(token)
    .bind(lease_seconds)
    .fetch_optional(pool)
    .await?;

    row.map(|row| {
        Ok(Claim {
            id: row.try_get("id")?,
            token,
            attempt: row.try_get("attempt")?,
            config: row.try_get("request_config")?,
        })
    })
    .transpose()
}

fn permitted_ip(ip: IpAddr) -> bool {
    let routable = match ip {
        IpAddr::V4(ip) => {
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_unspecified()
                && !ip.is_broadcast()
                && !ip.is_multicast()
                && ip.octets()[0] != 0
                && ip.octets()[0] < 224
                && !(ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        IpAddr::V6(ip) => {
            (ip.segments()[0] & 0xe000) == 0x2000
                && !ip.is_loopback()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_unique_local()
                && !ip.is_unicast_link_local()
                && ip.to_ipv4_mapped().is_none()
        }
    };

    routable
        && !special_use_networks()
            .iter()
            .any(|network| network.contains(&ip))
}

fn special_use_networks() -> &'static [ipnet::IpNet] {
    static NETWORKS: OnceLock<Vec<ipnet::IpNet>> = OnceLock::new();
    NETWORKS.get_or_init(|| {
        [
            "192.0.0.0/24",
            "192.0.2.0/24",
            "192.88.99.0/24",
            "198.18.0.0/15",
            "198.51.100.0/24",
            "203.0.113.0/24",
            "2001::/23",
            "2001:db8::/32",
            "2002::/16",
            "3fff::/20",
        ]
        .into_iter()
        .map(|network| network.parse().expect("valid special-use IP network"))
        .collect()
    })
}

fn private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_unique_local() || ip.is_loopback(),
    }
}

async fn deliver(
    claim: &Claim,
    allow_loopback: bool,
    runtime: &ExecutorRuntime,
) -> Result<u16, &'static str> {
    let config = &claim.config;
    let mut url = reqwest::Url::parse(config["url"].as_str().ok_or("invalid_url")?)
        .map_err(|_| "invalid_url")?;

    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("invalid_url");
    }

    if let Some(query) = config["query_params"].as_object() {
        let mut pairs = url.query_pairs_mut();
        for (name, value) in query {
            pairs.append_pair(name, value.as_str().ok_or("invalid_query")?);
        }
    }

    let host = url.host_str().ok_or("invalid_url")?.to_owned();
    let port = url.port_or_known_default().ok_or("invalid_url")?;

    let mut addresses: Vec<_> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|_| "dns_failure")?
        .collect();
    addresses.sort_unstable();
    addresses.dedup();

    let private_allowed = runtime.config.allows_private_host(&host);

    if addresses.is_empty()
        || addresses.iter().any(|address| {
            !(permitted_ip(address.ip())
                || private_allowed && private_ip(address.ip())
                || allow_loopback && address.ip().is_loopback())
        })
    {
        return Err("destination_denied");
    }

    let client = http_client(runtime, &host, &addresses)?;
    let method =
        reqwest::Method::from_bytes(config["method"].as_str().unwrap_or("POST").as_bytes())
            .map_err(|_| "invalid_method")?;
    let mut request = client
        .request(method, url)
        .timeout(Duration::from_secs(
            config["timeout_seconds"]
                .as_u64()
                .unwrap_or(30)
                .clamp(MIN_TIMEOUT_SECONDS as u64, MAX_TIMEOUT_SECONDS as u64),
        ))
        .header("Idempotency-Key", claim.id.to_string());

    if let Some(headers) = config["headers"].as_object() {
        for (name, value) in headers {
            let header_name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| "invalid_header")?;

            if name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case("idempotency-key") {
                return Err("invalid_header");
            }

            let value = value.as_str().ok_or("invalid_header")?;
            let resolved;

            let value = if let Some(reference) =
                value.strip_prefix("${").and_then(|s| s.strip_suffix('}'))
            {
                if !reference.starts_with("CRON_VAR_") || !runtime.config.allows_secret_host(&host)
                {
                    return Err("secret_not_authorized");
                }
                resolved = std::env::var(reference).map_err(|_| "secret_unavailable")?;
                resolved.as_str()
            } else {
                value
            };

            if value.contains("${") {
                return Err("invalid_header");
            }

            let header_value =
                reqwest::header::HeaderValue::from_str(value).map_err(|_| "invalid_header")?;
            request = request.header(header_name, header_value);
        }
    }

    if !config["body"].is_null() {
        let body = serde_json::to_vec(&config["body"]).map_err(|_| "invalid_body")?;
        if body.len() > 1_048_576 {
            return Err("body_too_large");
        }
        request = request
            .header("content-type", "application/json")
            .body(body);
    }

    let mut response = request.send().await.map_err(|_| "unknown_outcome")?;
    let status = response.status().as_u16();

    // Drain small responses without buffering them so HTTP/1.1 connections can be reused.
    // A large, slow or broken body does not change an HTTP status already received.
    if response
        .content_length()
        .is_none_or(|length| length <= MAX_RESPONSE_DRAIN_BYTES as u64)
    {
        let _ = tokio::time::timeout(RESPONSE_DRAIN_TIMEOUT, async {
            let mut remaining = MAX_RESPONSE_DRAIN_BYTES;
            while let Ok(Some(chunk)) = response.chunk().await {
                if chunk.len() > remaining {
                    break;
                }
                remaining -= chunk.len();
            }
        })
        .await;
    }

    Ok(status)
}

struct ActiveExecution;

impl ActiveExecution {
    fn new() -> Self {
        crate::metrics::active_execution(1);
        Self
    }
}

impl Drop for ActiveExecution {
    fn drop(&mut self) {
        crate::metrics::active_execution(-1);
    }
}

#[instrument(
    skip(pool, claim, allow_loopback, runtime),
    fields(execution.id = %claim.id, execution.attempt = claim.attempt)
)]
async fn execute_with_policy(
    pool: PgPool,
    claim: Claim,
    allow_loopback: bool,
    runtime: Arc<ExecutorRuntime>,
) {
    let _active = ActiveExecution::new();
    let start = Instant::now();
    let mut heartbeat = tokio::time::interval(runtime.config.heartbeat_interval());
    heartbeat.tick().await;

    let delivery = deliver(&claim, allow_loopback, &runtime);
    tokio::pin!(delivery);

    let outcome = loop {
        tokio::select! {
            result = &mut delivery => break result,
            _ = heartbeat.tick() => {
                match sqlx::query(
                    "UPDATE job_executions
                     SET heartbeat_at = now(), lease_until = now() + ($3 * interval '1 second')
                     WHERE id = $1 AND claim_token = $2 AND status = 'running'
                       AND lease_until > now()",
                )
                .bind(claim.id)
                .bind(claim.token)
                .bind(runtime.config.lease_seconds)
                .execute(&pool)
                .await {
                    Ok(result) if result.rows_affected() == 1 => {},
                    _ => {
                        warn!(execution_id = %claim.id, "Execution lease lost");
                        return;
                    }
                }
            }
        }
    };

    let duration_ms = i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);

    let (status, http, code) = match outcome {
        Ok(code) if (200..300).contains(&code) => ("succeeded", Some(code as i16), None),
        Ok(code)
            if (code == 429 || code >= 500)
                && i64::from(claim.attempt)
                    < claim.config["max_attempts"].as_i64().unwrap_or(1) =>
        {
            ("retry_pending", Some(code as i16), Some("http_retryable"))
        }
        Ok(code) => ("failed", Some(code as i16), Some("http_error")),
        Err("unknown_outcome") => ("unknown", None, Some("unknown_outcome")),
        Err(code) => ("failed", None, Some(code)),
    };

    let backoff = claim.config["retry_backoff_seconds"]
        .as_i64()
        .unwrap_or(30)
        .clamp(MIN_RETRY_BACKOFF_SECONDS, MAX_RETRY_BACKOFF_SECONDS);

    let metric_outcome = match status {
        "succeeded" => "success",
        "retry_pending" => "retry",
        "unknown" => "unknown",
        _ => "failure",
    };

    match sqlx::query(
        "UPDATE job_executions
         SET status = $3, http_status_code = $4, error_code = $5, duration_ms = $6,
             finished_at = CASE WHEN $3 = 'retry_pending' THEN NULL ELSE now() END,
             next_attempt_at = CASE WHEN $3 = 'retry_pending'
                 THEN now() + ($7 * interval '1 second') ELSE NULL END,
             claim_token = NULL, worker_id = NULL, lease_until = NULL
         WHERE id = $1 AND claim_token = $2 AND status = 'running' AND lease_until > now()",
    )
    .bind(claim.id)
    .bind(claim.token)
    .bind(status)
    .bind(http)
    .bind(code)
    .bind(duration_ms)
    .bind(backoff)
    .execute(&pool)
    .await
    {
        Ok(result) if result.rows_affected() == 1 => {
            crate::metrics::execution(metric_outcome, duration_ms as f64 / 1000.0);

            if status == "unknown" {
                warn!(error_code = code, duration_ms, "Execution outcome unknown");
            } else {
                tracing::debug!(
                    outcome = metric_outcome,
                    http_status_code = http,
                    error_code = code,
                    duration_ms,
                    "Execution attempt completed"
                );
            }
        }
        Ok(_) => {
            warn!(
                execution_id = %claim.id,
                outcome = metric_outcome,
                http_status_code = http,
                error_code = code,
                duration_ms,
                "Execution ownership lost before completion"
            );
        }
        Err(error) => {
            error!(
                %error,
                execution_id = %claim.id,
                outcome = metric_outcome,
                http_status_code = http,
                error_code = code,
                duration_ms,
                "Could not record execution result"
            );
        }
    }
}

#[instrument(skip(pool, shutdown, config))]
pub async fn run(pool: PgPool, mut shutdown: watch::Receiver<bool>, config: ExecutorConfig) {
    run_with_policy(
        pool,
        &mut shutdown,
        false,
        Arc::new(ExecutorRuntime::new(config)),
    )
    .await;
}

async fn run_with_policy(
    pool: PgPool,
    shutdown: &mut watch::Receiver<bool>,
    allow_loopback: bool,
    runtime: Arc<ExecutorRuntime>,
) {
    let worker = Uuid::new_v4();
    let mut tasks = JoinSet::new();

    loop {
        if *shutdown.borrow() {
            break;
        }

        match sqlx::query(
            "UPDATE job_executions
             SET status = 'unknown', finished_at = now(), termination_reason = 'lease_expired',
                 claim_token = NULL, worker_id = NULL, lease_until = NULL
             WHERE status = 'running' AND lease_until <= now()",
        )
        .execute(&pool)
        .await
        {
            Ok(result) => {
                for _ in 0..result.rows_affected() {
                    crate::metrics::recovery("lease_expired");
                }
            }
            Err(error) => warn!(%error, "Execution recovery failed"),
        }

        while tasks.len() < runtime.config.max_concurrency && !*shutdown.borrow() {
            match claim(&pool, worker, runtime.config.lease_seconds).await {
                Ok(Some(work)) => {
                    tasks.spawn(execute_with_policy(
                        pool.clone(),
                        work,
                        allow_loopback,
                        runtime.clone(),
                    ));
                }
                Ok(None) => break,
                Err(error) => {
                    warn!(%error, "Execution claim failed");
                    break;
                }
            }
        }

        tokio::select! {
            _ = shutdown.changed() => {},
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = result {
                    error!(%error, "Execution task failed");
                }
            },
            _ = tokio::time::sleep(runtime.config.poll_interval) => {},
        }
    }

    if tokio::time::timeout(runtime.config.drain_timeout, async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}

        if let Err(error) = sqlx::query(
            "UPDATE job_executions
             SET status = 'interrupted', finished_at = now(), termination_reason = 'shutdown_deadline',
                 claim_token = NULL, worker_id = NULL, lease_until = NULL
             WHERE status = 'running' AND worker_id = $1 AND lease_until > now()",
        )
        .bind(worker)
        .execute(&pool)
        .await
        {
            error!(%error, "Could not record interrupted executions");
        }
    }
}

#[cfg(test)]
mod tests;
