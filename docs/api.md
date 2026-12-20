# REST API

## OpenAPI and interactive documentation

The running service exposes its OpenAPI 3.1 specification and Swagger UI:

- [Swagger UI](http://127.0.0.1:8080/docs/) — explore the API and try requests.
- [OpenAPI JSON](http://127.0.0.1:8080/openapi.json) — machine-readable specification for integrations and client generation.

The documentation is accessible without credentials. Administrative operations still require the `x-api-key` header. Use **Authorize** in Swagger UI to enter the key for test requests. All examples below use `$API_KEY` or the repository example key placeholder; never commit a real secret.

Swagger UI and `/openapi.json` are served from the API origin, and the application does not configure cross-origin browser access. For a separate browser UI, prefer serving that UI from the same origin behind a reverse proxy. If cross-origin access is required, configure the proxy to handle `OPTIONS` preflight requests, allow only explicitly trusted origins and the required methods (`GET`, `POST`, `PUT`, `DELETE`, and `OPTIONS`), allow the `x-api-key` and `Content-Type` headers, and keep authentication on the actual requests. Never embed the admin secret in a public frontend or bundle.

## Endpoints

Administrative routes require `x-api-key`. Cron schedules accept five fields (seconds are zero) or six fields (seconds first), with IANA time zones. Create and update reject malformed or unsupported expressions and schedules without a future occurrence, such as February 31, with `422 Unprocessable Entity`.

| Method | Path | Operation |
| --- | --- | --- |
| `GET` | `/health/live` | Liveness |
| `GET` | `/health/ready` | Database readiness and drain state |
| `GET` | `/v1/nodes` | List live nodes with role `master` or `worker` |
| `POST` | `/v1/jobs` | Create a schedule and its HTTP request configuration |
| `GET` | `/v1/jobs` | List non-deleted jobs using `limit` and `offset` |
| `GET` | `/v1/jobs/{id}` | Read a schedule and its request configuration |
| `PUT` | `/v1/jobs/{id}` | Replace schedule and request configuration |
| `DELETE` | `/v1/jobs/{id}` | Soft-delete a schedule |
| `POST` | `/v1/jobs/{id}/trigger` | Queue one immediate manual execution for an active job |
| `POST` | `/v1/jobs/trigger-all` | Queue one immediate manual execution for every active job |
| `GET` | `/v1/jobs/{id}/executions` | Read execution history using `limit` and `offset` |
| `GET` | `/v1/executions/{id}` | Read execution and attempt history |

## Cron syntax and deterministic H

Field order for five fields is minute, hour, day of month, month, day of week; seconds default to zero. Six fields add seconds first. Named months and weekdays are accepted, such as `JAN` and `THU`. Unsupported field counts, seven-field expressions, and impossible schedules are rejected. Expressions are evaluated in the configured IANA time zone and stored as UTC occurrence times. A nonexistent spring-forward local time moves to the next valid instant; an ambiguous fall-back local time runs once at the first matching instant.

Uppercase `H` is supported only as a complete field in seconds, minutes, and hours. `H/5`, ranges or lists containing `H`, lowercase `h`, and `H` in day-of-month, month, or day-of-week fields are rejected. `H` resolves deterministically from the job's UUID v7 using standard XXH64 over the 16 raw UUID bytes in canonical order with fixed seeds `0` for seconds, `1` for minutes, and `2` for hours, modulo `60`, `60`, and `24`. In five-field syntax the first two fields are minutes and hours, so their seeds follow field meaning. Collisions between jobs are valid and independent.

Jobs store the original `schedule` and return `resolved_schedule` on detail and list responses with `H` replaced by decimal values while preserving the field count. A new job generates its UUID v7 before resolution; edits and renames keep the same ID and therefore the same resolved values.

## Jobs

A job has a UUID v7 assigned by the application and a name that is unique among jobs that have not been deleted. Names are 1–63 characters long, start with a lowercase letter or digit, and contain only lowercase ASCII letters, digits, hyphens, and underscores. Duplicate active names return `409 Conflict`. You can rename a job without changing its ID. Each job owns one schedule and one HTTP request configuration; two jobs may use the same URL and schedule with distinct IDs and names.

Example job request (single line):

```sh
curl --fail-with-body -X POST http://127.0.0.1:8080/v1/jobs -H "x-api-key: $API_KEY" -H 'content-type: application/json' -d '{"name":"daily-report","schedule":"0 9 * * *","timezone":"America/New_York","url":"https://reports.example.com/run","method":"POST","headers":{"authorization":"${CRON_VAR_REPORT_TOKEN}"},"body":{"kind":"daily"},"timeout_seconds":30,"max_attempts":3,"retry_backoff_seconds":30}'
```

Job request configuration is validated when a job is created or updated. `url` is required; `method` defaults to `POST`, `headers` and `query_params` default to `{}`, `timeout_seconds` defaults to 30 (1–3600), `max_attempts` defaults to 1 (at least 1), and `retry_backoff_seconds` defaults to 30 (0–86400). Header and query parameter values must be strings. Header names and literal values must be valid HTTP syntax, and `Host` and `Idempotency-Key` are reserved case-insensitively. A `${CRON_VAR_NAME}` secret placeholder must be the entire header value; secret resolution, host authorization, and destination checks happen at delivery time. Obsolete grouped payloads containing `targets`, and mixed flat/grouped payloads, are rejected with `422 Unprocessable Entity` without changing stored jobs. An identical `PUT` is a no-op and does not increment job or configuration versions. An effective edit increments the job version and `scheduler_state.version` in the same transaction.

Job responses omit persisted next-run fields. Detail responses include the full request configuration; list items omit `headers`, `query_params`, and `body`.

## Nodes and roles

`GET /v1/nodes` requires the admin key and returns live registrations with existing metadata plus `role`, either `master` or `worker`. The role comes from one consistent database query against the valid singleton leadership grant. At most one live node is `master`; during an election all live nodes may be `worker`. Expired registrations are omitted even if cleanup has not deleted their rows. No response exposes secrets.

```sh
curl --fail-with-body http://127.0.0.1:8080/v1/nodes -H "x-api-key: $API_KEY"
```

Example response:

```json
{
  "items": [
    {
      "id": "0190f3c2-7a1b-7c4d-8e9f-0a1b2c3d4e5f",
      "hostname": "node-a",
      "ip_address": "172.18.0.2",
      "http_port": 8080,
      "started_at": "2026-12-20T12:00:00Z",
      "lease_until": "2026-12-20T12:00:10Z",
      "role": "master"
    },
    {
      "id": "0190f3c2-7a2b-7c4d-8e9f-0a1b2c3d4e6f",
      "hostname": null,
      "ip_address": null,
      "http_port": null,
      "started_at": "2026-12-20T12:00:02Z",
      "lease_until": "2026-12-20T12:00:12Z",
      "role": "worker"
    }
  ],
  "count": 2
}
```

`hostname`, `ip_address`, and `http_port` are nullable diagnostic metadata. A live node has a PostgreSQL lease refreshed by its three-second heartbeat, which shows recent coordination rather than immediate process health or delivery capacity; use `/health/live` and `/health/ready` for current health. See [leadership, lease timing, and fencing](architecture.md#leadership-lease-timing-and-fencing).

## Manual dispatch

Both trigger endpoints require the admin API key and return `202 Accepted` with `jobs_triggered` and `executions_queued` counts only after the batch commits. Any replica can accept triggers, including workers that do not hold leadership. Each dispatch uses a short `REPEATABLE READ` transaction: it selects eligible job IDs without row locks, then inserts one fresh execution per job in a single `INSERT ... SELECT` using fresh UUID v7 execution IDs and copying the job version and request configuration from that snapshot. Concurrent edits, disables, or deletes after the snapshot affect subsequent dispatches. If the inserted row count differs from the selected count, or any error occurs, the whole batch rolls back and the API returns an error instead of acknowledging partial work; database lock waits are bounded. Scheduled in-memory progress and configuration versions are unchanged, and workers deliver queued rows asynchronously. Disabled jobs return `409 Conflict` for an individual trigger, and missing or deleted jobs return `404 Not Found`. Bulk triggering excludes disabled or deleted jobs and returns zero counts when none are eligible. Execution history identifies manual and scheduled dispatches through `trigger_kind`. Repeated triggers for the same job get distinct execution IDs and may share a timestamp; only scheduled executions are unique per job and scheduled time.

```sh
curl --fail-with-body -X POST "http://127.0.0.1:8080/v1/jobs/$JOB_ID/trigger" -H "x-api-key: $API_KEY"
curl --fail-with-body -X POST http://127.0.0.1:8080/v1/jobs/trigger-all -H "x-api-key: $API_KEY"
```

A `202 Accepted` response confirms that the trigger transaction committed and queued executions; it does not wait for delivery. The first history read may therefore still show `pending` or `running`. See [normal scheduling and delivery](architecture.md#normal-scheduling-and-delivery) for claim, lease, and delivery timing.

## Listing jobs

Use `limit` (default 25, range 1–100) and `offset` (default 0, non-negative) to read a page of jobs:

```sh
curl --fail-with-body "http://127.0.0.1:8080/v1/jobs?limit=25&offset=0" -H "x-api-key: $API_KEY"
```

```json
{
  "items": [],
  "limit": 25,
  "offset": 0,
  "has_more": false
}
```

Results exclude soft-deleted jobs, include disabled jobs, and are ordered by `created_at DESC, id DESC`. The server reads one extra row to derive `has_more` and does not return a total count. List items are lightweight and include `schedule` and `resolved_schedule`.

## Execution history

Use `limit` (default 25, maximum 100) and `offset` (default 0) to read a page of executions.

```sh
curl --fail-with-body "http://127.0.0.1:8080/v1/jobs/$JOB_ID/executions?limit=25&offset=50" -H "x-api-key: $API_KEY"
curl --fail-with-body "http://127.0.0.1:8080/v1/executions/$EXECUTION_ID" -H "x-api-key: $API_KEY"
```

```json
{
  "items": [],
  "limit": 25,
  "offset": 50,
  "has_more": false
}
```

Results are sorted by `scheduled_at DESC, id DESC`. The server reads one extra row to decide whether `has_more` is true and does not count the entire history. Increment `offset` by `limit` to request the next page. New executions may shift results between offset requests. Request snapshots, resolved secrets, and response bodies are never returned by history endpoints.

Each entry in `attempts` records only the outcome of that attempt. Claiming a retry clears previous result fields, so an interrupted or unknown attempt does not inherit an earlier HTTP status, duration, error, or termination reason. Statuses are `pending`, `running`, `retry_pending`, `succeeded`, `failed`, `interrupted`, and `unknown`. Unknown or interrupted attempts are not automatically replayed; inspect the destination and use a fresh manual trigger if a new request is intended.
