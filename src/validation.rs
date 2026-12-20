use chrono::Utc;
use reqwest::header::{HeaderName, HeaderValue};
use serde_json::Value;
use uuid::Uuid;

pub const MIN_TIMEOUT_SECONDS: i64 = 1;
pub const MAX_TIMEOUT_SECONDS: i64 = 3600;
pub const MIN_MAX_ATTEMPTS: i64 = 1;
pub const MIN_RETRY_BACKOFF_SECONDS: i64 = 0;
pub const MAX_RETRY_BACKOFF_SECONDS: i64 = 86_400;

pub fn valid_job_name(name: &str) -> bool {
    let bytes = name.as_bytes();

    (1..=63).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
}

pub fn validate_schedule(expression: &str, timezone: &str, job_id: Uuid) -> Result<(), String> {
    let schedule = crate::scheduler::cron::parse(expression, job_id)
        .map_err(|error| format!("invalid cron expression: {error}"))?;

    let timezone = jiff::tz::TimeZone::get(timezone)
        .map_err(|_| format!("unknown IANA timezone: {timezone}"))?;

    crate::scheduler::cron::next_occurrence(schedule.cron(), &timezone, Utc::now())
        .map_err(|error| format!("cron expression has no valid occurrence: {error}"))?;

    Ok(())
}

pub fn validate_request(
    url: &str,
    method: &str,
    headers: &Value,
    query: &Value,
) -> Result<(), String> {
    let parsed = reqwest::Url::parse(url).map_err(|_| "request URL is invalid".to_owned())?;

    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.username() != ""
        || parsed.password().is_some()
    {
        return Err(
            "request URL must be HTTP(S), include a host, and contain no credentials".into(),
        );
    }

    reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|_| "HTTP method is invalid".to_owned())?;

    let Some(headers) = headers.as_object() else {
        return Err("headers must be a JSON object with string values".into());
    };
    let Some(query) = query.as_object() else {
        return Err("query_params must be a JSON object with string values".into());
    };

    for (name, value) in headers {
        if name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case("idempotency-key") {
            return Err("Host and Idempotency-Key headers are reserved".into());
        }

        HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| "invalid HTTP header name".to_owned())?;

        let value = value
            .as_str()
            .ok_or_else(|| "header values must be strings".to_owned())?;

        if let Some(reference) = secret_reference(value) {
            if !valid_secret_reference(reference) {
                return Err("invalid CRON_VAR_ secret reference".into());
            }
        } else {
            if value.contains("${") {
                return Err("secret placeholders must be the entire header value".into());
            }
            HeaderValue::from_str(value).map_err(|_| "invalid HTTP header value".to_owned())?;
        }
    }

    for value in query.values() {
        value
            .as_str()
            .ok_or_else(|| "query_params values must be strings".to_owned())?;
    }

    Ok(())
}

fn secret_reference(value: &str) -> Option<&str> {
    value
        .strip_prefix("${")
        .and_then(|value| value.strip_suffix('}'))
}

fn valid_secret_reference(reference: &str) -> bool {
    reference.strip_prefix("CRON_VAR_").is_some_and(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    })
}
