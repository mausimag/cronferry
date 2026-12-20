# Configuration and operations

The Compose application runs with UID/GID 10001, a read-only root filesystem, dropped Linux capabilities, and a `/tmp` tmpfs. PostgreSQL uses a named volume for local development. For persistent deployments, use an operated PostgreSQL service with appropriate access controls and backups.

## Configuration

The binary reads process environment variables and loads `.env` for local development. `DATABASE_URL` and `API_KEY` are required for `serve`; `migrate` requires only `DATABASE_URL` and the optional pool limit.

| Variable | Default | Description |
| --- | --- | --- |
| `HTTP_HOST` | `127.0.0.1` | API bind address; use `0.0.0.0` inside a container |
| `HTTP_PORT` | `8080` | API port; `0` asks the OS for an ephemeral port |
| `HTTP_DRAIN_TIMEOUT_SECONDS` | `30` | Maximum API request drain time after SIGINT/SIGTERM (1–300 seconds) |
| `DATABASE_URL` | — | PostgreSQL connection URL |
| `DATABASE_MAX_CONNECTIONS` | `10` | SQLx pool size |
| `API_KEY` | — | Admin key, minimum 32 characters; sent as `x-api-key` |
| `SCHEDULER_NODE_HOSTNAME` | auto | Optional hostname label for membership diagnostics. Use a non-sensitive label. |
| `RUST_LOG` | `info` | `tracing` filter |
| `OTEL_SERVICE_NAME` | `cronferry` | OpenTelemetry resource service name |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | Generic OTLP/HTTP endpoint; enables trace and metric export when valid |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | — | Optional trace-specific endpoint |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | — | Optional metric-specific endpoint |
| `OTEL_TRACES_EXPORTER` | `otlp` when endpoint exists | Set to `none` to disable trace export |
| `OTEL_METRICS_EXPORTER` | `otlp` when endpoint exists | Set to `none` to disable metric export |
| `CRON_ALLOWED_PRIVATE_HOSTS` | empty | Comma-separated exact hostnames, or `*` to allow all private and loopback destinations |
| `CRON_SECRET_ALLOWED_HOSTS` | empty | Exact hostnames permitted to receive `${CRON_VAR_NAME}` header values |
| `CRON_VAR_*` | — | Secret environment values resolved only at request time |

Docker Compose also accepts `POSTGRES_PORT` (default `5432`) and `POSTGRES_PASSWORD` (default `cronferry`, for local development). Keep `DATABASE_URL` consistent with those settings when running the binary on the host.

Leadership timing is fixed in the service: every replica renews node presence and checks leadership every **3 seconds** using PostgreSQL `clock_timestamp()`, node and leader leases last **10 seconds**, the master polls `scheduler_state.version` every **5 seconds**, and missed occurrences are skipped after **10 seconds** of lateness. Transactions that coordinate or fence leadership also use a transaction-local **5-second** `idle_in_transaction_session_timeout`, so a paused client holding a lock is aborted below the lease bound and cannot block takeover indefinitely. Every replica runs the same deployment mode.

## Executor settings

All of these values are read at startup. Each replica has its own concurrency limit and HTTP connection cache.

| Variable | Default | Meaning |
| --- | ---: | --- |
| `EXECUTOR_MAX_CONCURRENCY` | `32` | Maximum HTTP attempts running at the same time in one replica (1–4096). |
| `EXECUTOR_LEASE_SECONDS` | `60` | How long a worker owns a claimed execution without renewing its lease (4–3600 seconds). The worker renews the lease every quarter of this duration. |
| `EXECUTOR_POLL_INTERVAL_MS` | `1000` | How long an idle executor waits before checking PostgreSQL for eligible work (1–60000 ms). A completed attempt can wake it earlier. |
| `EXECUTOR_DRAIN_TIMEOUT_SECONDS` | `30` | How long to let in-flight HTTP attempts finish during shutdown (1–300 seconds). After this time, remaining local work is interrupted. |
| `HTTP_CLIENT_CACHE_SIZE` | `64` | Maximum cached HTTP clients per replica (1–4096). Clients are keyed by destination hostname and validated socket addresses; the least recently used entry is evicted first. |
| `HTTP_POOL_MAX_IDLE_PER_HOST` | `2` | Maximum idle connections retained per host in each client's pool (0–64). Zero disables idle connection reuse. |
| `HTTP_POOL_IDLE_TIMEOUT_SECONDS` | `30` | How long an unused connection remains available for reuse (1–3600 seconds). Increase it if repeated requests to the same host are farther apart. |

For example, set `EXECUTOR_MAX_CONCURRENCY=8` to limit a small instance, or increase `HTTP_POOL_IDLE_TIMEOUT_SECONDS` to keep connections available longer. When using multiple replicas, the aggregate execution concurrency is the sum of their limits.

### Sizing example

Using the defaults, each replica can use at most `DATABASE_MAX_CONNECTIONS=10` PostgreSQL connections and run at most `EXECUTOR_MAX_CONCURRENCY=32` concurrent HTTP attempts. The master is also a full replica, so with three replicas the upper bounds are `3 × 10 = 30` pooled database connections and `3 × 32 = 96` HTTP attempt slots. During a rolling deployment, old and new replicas can overlap; for example, two steady replicas plus one overlapping replica can briefly reach `3 × 10 = 30` connections and `3 × 32 = 96` slots even before other database clients, monitoring, or administration connections are counted. Size PostgreSQL `max_connections` and pool headroom for that overlap, not only the steady replica count, and leave capacity for short coordination, claim, and lease-heartbeat queries.

These are upper bounds, not measured throughput. Concurrent HTTP slots describe how many requests a replica can hold in flight; actual requests per second depend on destination latency, timeouts, retries, payload sizes, and available database and network capacity. See the [local measurements](measurements.md) for single-host results, which are not production capacity claims. A long HTTP attempt occupies one executor slot until it completes, times out, or is drained, but it does not hold a SQLx connection or database transaction while waiting for the destination: the claim commits and releases its connection before the request starts, and lease heartbeats use brief pooled queries.

The executor discards small response bodies in chunks to make HTTP connections reusable. The drain is bounded to 64 KiB and one second; larger or slower bodies are dropped, and a received HTTP status is retained. Response bodies are not persisted.

## Scheduler leadership and diagnostics

Every replica generates a fresh node UUID on boot and registers in `scheduler_nodes`. The singleton `scheduler_leader` row authorizes scheduled inserts. Any live replica can acquire it after the previous ten-second lease expires; every acquisition increments `epoch` and records a database-clock `promoted_at`. Every promotion schedules strictly after `promoted_at` and never backfills the gap. If A dies at 09:59:59 and B promotes at 10:00:03, the unrecorded 10:00 occurrence is intentionally skipped. The new master loads enabled jobs and request configuration from a consistent snapshot, then polls configuration every five seconds.

A replica's role is derived from the valid grant. Inspect it through the authenticated API:

```sh
curl --fail-with-body http://127.0.0.1:8080/v1/nodes -H "x-api-key: $API_KEY"
```

The response lists live nodes with existing metadata and `role` (`master` or `worker`). At most one live node is `master`; all live nodes may appear as `worker` during an election. No peer addresses, ports, or secrets are used for coordination; nodes never contact each other.

Inspect coordination state directly with PostgreSQL time:

```sql
SELECT id, hostname, host(ip_address) AS client_ip, http_port, started_at, lease_until,
       lease_until - now() AS remaining
FROM scheduler_nodes
WHERE lease_until > now()
ORDER BY id;
```

```sql
SELECT node_id, epoch, promoted_at, lease_until, lease_until - clock_timestamp() AS remaining
FROM scheduler_leader
WHERE id = 1;
```

- `Scheduler node registered` records the first successful coordination transaction for a process. The `node_id` matches the OpenTelemetry `service.instance.id` attribute.
- `Scheduler leadership acquired` records a committed grant or a new epoch. `Scheduler leadership changed; rebuilding` indicates the old scheduler task was cancelled and joined before a fresh snapshot build.
- `Scheduler leadership lost` means another valid node holds the grant or this node withdrew. `Scheduler leadership uncertain; pausing local scheduling` means renewal or coordination failed/timed out; in-flight loads and materializations are cancelled and scheduling stays paused until `Scheduler leadership confirmed; resuming` confirms the same grant.
- `Schedule snapshot loaded` includes `version`, `jobs`, `reason` (`startup`, `version_change`, or `stale_job`), and `duration_ms`. Failed refreshes log `Schedule snapshot load failed` and keep the last valid snapshot.
- `Missed occurrence skipped` reports occurrences beyond the ten-second lateness tolerance. `Job row locked; deferring occurrence` reports a bounded lock timeout followed by a five-second per-job backoff.
- Hostname detection tries `SCHEDULER_NODE_HOSTNAME`, `HOSTNAME`, `COMPUTERNAME`, then Linux hostname files. The IP is the PostgreSQL client address and may be a proxy or NAT gateway.

| Observation | Interpretation and response |
| --- | --- |
| Registration or coordination fails | Check table permissions, pool availability, and locks on `scheduler_nodes` and `scheduler_leader`. Coordination uses bounded lock and statement timeouts; HTTP delivery and the API continue while scheduling is paused. |
| Leadership changes repeatedly | Check restarts, pauses, database latency, and clock skew. Lease duration is ten seconds and heartbeat period is three seconds. |
| Snapshot load fails | The last valid snapshot remains active while the grant stays valid. Check the `reason` field and database logs. Malformed stored rows are skipped with sanitized warnings. |
| A job row is busy | Materialization uses bounded lock waits. That job backs off for five seconds while other jobs proceed; occurrences over ten seconds late are skipped. |
| Executions exist but remain pending | Check worker capacity, `next_attempt_at`, destination latency, and destination allowlists. The scheduling grace period does not discard queued work. |
| A master stopped without releasing its grant | The grant expires after ten seconds using PostgreSQL time; the next live candidate promotes with a new epoch. |
| No master is visible | All live nodes show `worker` and `scheduler_leader` has no unexpired `node_id`. Check that at least one replica is live, coordination queries are succeeding, and database time and locks are healthy; a candidate promotes on a heartbeat after the lease expires. See [takeover with a stale master](architecture.md#takeover-with-a-stale-master). |
| Scheduled runs are absent | Confirm the job is enabled, not deleted, and has a valid `resolved_schedule`; check that a master exists, snapshot/version logs are advancing, and the run was not skipped by lateness or deferred by a bounded job-row lock. See [lateness, retries, and snapshot reloads](architecture.md#lateness-retries-and-snapshot-reloads). |
| An administrative request returns 401 | Send the configured `API_KEY` in the `x-api-key` header, confirm any reverse proxy forwards it, and check the client is using the intended value. Keep the key out of browser bundles and logs. See [REST API](api.md#openapi-and-interactive-documentation). |
| An outbound destination is rejected | Inspect the execution `error_code`: private or loopback destinations need an exact `CRON_ALLOWED_PRIVATE_HOSTS` entry while special-use ranges stay blocked, and secret forwarding additionally needs an exact `CRON_SECRET_ALLOWED_HOSTS` entry. See [private destinations and secrets](#private-destinations-and-secrets). |

For delivery failures, a retry keeps the same execution ID and idempotency key, while `unknown` and `interrupted` outcomes are not replayed automatically; see [long-running deliveries and scale-in](#long-running-deliveries-and-scale-in) and [long HTTP delivery and recovery](architecture.md#long-http-delivery-and-recovery). A manual trigger always creates a new execution ID and idempotency key, so triggering after an ambiguous outcome can duplicate an external effect if the original request already reached the target. Check the destination's records and idempotency behavior before triggering.

On materialization, the ten-second lateness tolerance applies to the current due occurrence, not to every intermediate second of a backlog. A continuously active master processing the 10:00:01 occurrence of a per-second schedule at 10:00:04.2 inserts 10:00:01 once and advances directly to 10:00:05; 10:00:02 through 10:00:04 are omitted by design, and occurrences more than ten seconds late are skipped without execution. There is no catch-up replay loop. Graceful shutdown releases only the matching node/epoch grant and removes the node safely. A stale withdrawal cannot clear a successor. Expired node rows are cleaned in bounded batches without deleting `scheduler_leader` or resetting `epoch`.

## Long-running deliveries and scale-in

CronFerry observes the HTTP exchange. An immediate acknowledgement releases the slot after the response even if the target continues processing. A synchronous target holds a slot until completion or timeout. The target's `timeout_seconds` allows 1–3,600 seconds including connection and response overhead. For work that can take a full hour, consider acknowledging early and tracking completion at the destination. Check proxy and load-balancer timeouts too.

| Event during delivery | Expected behavior |
| --- | --- |
| Leadership moves or the master steps down | Existing HTTP deliveries keep renewing their execution leases; losing leadership does not cancel delivery. |
| Scale-in of another replica | The live claim stays owned by the original worker; another executor does not steal it while the lease is valid. |
| Another occurrence becomes due | It gets a distinct execution ID and idempotency key. Both requests can overlap. Enforce per-job serialization at the destination if required. |
| SIGTERM reaches the executing replica | New claims stop. After `EXECUTOR_DRAIN_TIMEOUT_SECONDS`, still-owned attempts become `interrupted` with reason `shutdown_deadline`. |
| The worker disappears or loses its lease | A surviving executor marks the expired attempt `unknown` with reason `lease_expired`. |
| The target accepts a request but the response is lost | The outcome can be `unknown`. Check target records before any manual replay. |

CronFerry does not automatically replay `unknown` or `interrupted` attempts. A retry keeps its execution ID and idempotency key. A manual trigger creates a new identity and can repeat the remote effect; any worker replica can accept the trigger.

Estimate average occupied slots as `occurrences per hour × jobs × average attempts per occurrence × average HTTP duration in hours`. Twenty hourly jobs with one attempt and 55-minute responses occupy about 18.3 slots on average. If they start together, they need 20 slots at once. Allow additional capacity for retries, manual requests, and scale-in.

## Telemetry

If an OTLP endpoint is absent, the service emits JSON logs locally and does not attempt export. If exporter initialization fails, it logs a warning and continues without that signal. Trace spans include HTTP method, matched route, and status; incoming W3C `traceparent` is propagated. Metrics use bounded attributes and cover HTTP request count/duration, scheduler delay and snapshot reloads, execution outcome/duration/active count, and lease recovery. No job, URL, secret, or execution ID is used as a metric attribute.

Individual HTTP attempt results are logged at `DEBUG` with outcome, status, sanitized error code, and duration. Unknown delivery outcomes are logged at `WARN`. Execution outcome metrics and completion logs are emitted only after the completion update confirms exactly one persisted row. Lost ownership is logged at `WARN`, and completion write failures are logged at `ERROR`; neither resends the HTTP request. Use `RUST_LOG=info,cronferry::executor=debug` to inspect individual attempts. Scheduler snapshot logs include `reason` and `duration_ms`; coordination and leadership transition logs include `node_id`, `epoch`, and `promoted_at` where applicable.

## Private destinations and secrets

Private and loopback addresses are blocked by default. For an internal service, set an exact hostname such as `CRON_ALLOWED_PRIVATE_HOSTS=api.internal.example.com`. Multiple names can be separated by commas.

For a trusted internal deployment, `CRON_ALLOWED_PRIVATE_HOSTS=*` permits any private or loopback destination. It emits a warning during startup and must be used alone. Link-local addresses (including cloud metadata addresses), multicast, unspecified addresses, and blocked special-use ranges stay prohibited. DNS resolution is validated and pinned, proxies and redirects are disabled, and TLS certificate validation remains enabled.

Secret forwarding has its own exact-host allowlist, `CRON_SECRET_ALLOWED_HOSTS`. The private-host wildcard does not grant permission to forward secrets. Use `${CRON_VAR_NAME}` as the entire value of a header instead of putting actual credentials in job definitions. Secrets are resolved only at execution time and never returned or logged.

## Migrations and rolling deployments

The binary applies embedded migrations on startup. Run `cronferry migrate` to apply them separately. **This pre-release replacement has one initial migration and no compatibility path for older database schemas.** The initial migration now omits persisted next-run cursors, creates the singleton `scheduler_leader` row, and keeps the `scheduled`-only uniqueness constraint on `(job_id, scheduled_at)`. SQLx rejects older migration checksums. Recreate disposable development databases before using this build; do not edit SQLx history or mix old and new binaries against the same database. Preserve the maintainer's local database and `.env` during development.

PostgreSQL is the durable source of truth. Back it up and monitor connection capacity, storage, table/index growth, and replica lag. If a worker disappears mid-request, its lease expires and the execution becomes `unknown`; inspect the destination's idempotency records before any manual replay. All replicas in a deployment run the same build.

For shutdown, set the container termination grace period above the sum of `HTTP_DRAIN_TIMEOUT_SECONDS` and `EXECUTOR_DRAIN_TIMEOUT_SECONDS`, with extra time for coordinator withdrawal, database cleanup, and telemetry shutdown. In Compose this is `CRONFERRY_STOP_GRACE_PERIOD` (default `65s`).
