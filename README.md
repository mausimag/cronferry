# CronFerry

[![CI](https://github.com/mausimag/cronferry/actions/workflows/ci.yml/badge.svg)](https://github.com/mausimag/cronferry/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**An HTTP cron scheduler written in Rust, coordinated through PostgreSQL.**

Use CronFerry to call an API on a schedule: refresh a cache, send a report, or run maintenance tasks. Create and manage jobs through HTTP. Run one replica or several; PostgreSQL stores jobs and executions, elects one scheduler master, and coordinates renewable execution leases.

[Quick start](#quick-start) · [Architecture](#architecture) · [API](docs/api.md) · [Configuration](docs/operations.md)

## Features

- Five-field crontab expressions with zero seconds, or six-field expressions with seconds first, IANA time zones, and deterministic `H` placeholders.
- One PostgreSQL-elected scheduler master for durable scheduled inserts; every replica serves the API and executes HTTP.
- Multiple replicas with transactional deduplication, renewable execution leases, and fencing against stale masters.
- One HTTP request per job, persistent retries, attempt history, manual dispatch from any replica, and offset pagination.
- OpenAPI specification generated from Rust types and interactive Swagger UI.
- Configurable HTTP concurrency, connection reuse, graceful shutdown, DNS pinning, API key authentication, and environment-based secret references.
- Structured JSON logs, OpenTelemetry traces and metrics, and health endpoints.

CronFerry is in early development (`0.1.0`) and uses a single pre-release schema. Recreate development databases when applying schema changes; there is no backward-compatibility migration path yet.

## Quick start

With Docker and Compose v2, clone the repository, create the local configuration, and replace `API_KEY` in `.env` with a randomly generated secret of at least 32 characters.

```sh
git clone https://github.com/mausimag/cronferry.git
cd cronferry
cp .env.example .env
# Edit API_KEY in .env before starting.
docker compose --profile app up --build -d --wait
```

Verify that the service is ready:

```sh
curl --fail http://127.0.0.1:8080/health/ready
```

Explore the interactive API documentation at [http://127.0.0.1:8080/docs/](http://127.0.0.1:8080/docs/) and download the specification from `/openapi.json`. Use the Authorize button to supply the API key before trying administrative operations.

To try two local replicas, real scheduled deliveries, deterministic `H` schedules, and a failover exercise, follow the [two-node local walkthrough](examples/http_test_server/README.md).

### Schedule an HTTP request

Set `API_KEY` in your shell to the value in `.env`, then create a job that makes a GET request every minute. The request is one line so it can be copied directly.

```sh
curl --fail-with-body -X POST http://127.0.0.1:8080/v1/jobs -H "x-api-key: $API_KEY" -H 'content-type: application/json' -d '{"name":"example-check","schedule":"* * * * *","timezone":"UTC","url":"https://example.com","method":"GET"}'
```

The API returns the new job ID. Use it to dispatch the job immediately and inspect its execution history:

```sh
JOB_ID='<id returned by the API>'
curl --fail-with-body -X POST "http://127.0.0.1:8080/v1/jobs/$JOB_ID/trigger" -H "x-api-key: $API_KEY"
curl --fail-with-body "http://127.0.0.1:8080/v1/jobs/$JOB_ID/executions" -H "x-api-key: $API_KEY"
```

Manual dispatch returns `202 Accepted` and queues one fresh execution per active job. A job's cron schedule continues independently. List jobs with `GET /v1/jobs?limit=25&offset=0`; the response is a page with `items`, `limit`, `offset`, and `has_more`, and list items omit request headers, query parameters, and bodies. Job detail and list items expose `resolved_schedule` with every supported `H` field replaced by its deterministic decimal value. See the [REST API reference](docs/api.md) for all endpoints, cron syntax, and request options.

## Architecture

Every replica runs the authenticated API, a lightweight leadership coordinator, and HTTP workers. Exactly one replica at a time holds the PostgreSQL leadership grant and runs the in-memory scheduler heap. Any replica, including the master, can deliver queued work.

```mermaid
flowchart LR
    Admin[Admin client] --> API[API on any replica]
    subgraph PG[PostgreSQL]
        State[(scheduler_state and jobs)]
        Leader[(scheduler_leader singleton)]
        Queue[(job_executions and attempts)]
        Nodes[(scheduler_nodes)]
    end
    API -->|Configure jobs| State
    API -->|Manual trigger| Queue
    Nodes -->|Heartbeat and election| Leader
    Leader -->|Valid grant| S[Scheduler master heap]
    State -->|Snapshot every 5 s| S
    S -->|Guarded scheduled insert| Queue
    Queue -->|Claim with SKIP LOCKED| W[HTTP worker on any replica]
    W -->|Pinned HTTP| Target[Destination]
    W -->|Persist outcome| Queue
```

Every promotion, including first startup, partial failover, and full restart, schedules strictly after the database promotion timestamp and never backfills the gap. Occurrences that become more than ten seconds late during continuous leadership are skipped; committed pending executions and retries are preserved. Manual triggers remain available and create fresh execution IDs with immutable request snapshots.

See the [architecture diagrams](docs/architecture.md) for normal scheduling, takeover with a stale master, long HTTP deliveries, fencing, and recovery.

**Scheduling guarantees and trade-offs**

- The master evaluates cron expressions in the configured time zone and stores logical scheduled times in UTC. Five-field expressions use second zero; six-field expressions use seconds first. `H` resolves from the job UUID with standard XXH64.
- A selected occurrence more than ten seconds late is skipped. This prevents a burst of stale requests after an outage or leadership change. Already queued executions and retries remain eligible for delivery.
- A retry retains the execution ID and `Idempotency-Key`. An ambiguous delivery or expired lease is recorded as `unknown` or `interrupted` and requires operator review before replay.
- The destination can use the idempotency key to deduplicate retries. A fresh manual trigger or a later occurrence receives a new key.
- Each replica runs up to 32 concurrent HTTP attempts by default; adjust the limit in [configuration](docs/operations.md). Leadership timing is fixed at a three-second heartbeat and ten-second lease. The cron dialect and DST behavior are described in the [API reference](docs/api.md).

## Development

For local development, use Rust 1.94.1 or newer, Docker Compose v2, and the Makefile.

```sh
docker compose up -d --wait
make migrate
make run
```

For quick no-database checks, run `make verify`. With PostgreSQL running and `DATABASE_URL` configured in `.env`, run `make release-check` for formatting, Clippy, tests, and SQLx metadata verification. To watch real deliveries and retries locally with two replicas, use the [local HTTP test server and curl walkthrough](examples/http_test_server/README.md).

| Documentation                                      | Contents                                                                   |
| -------------------------------------------------- | -------------------------------------------------------------------------- |
| [REST API](docs/api.md)                            | Job management, cron syntax, manual dispatch, nodes, and execution history  |
| [Configuration and operations](docs/operations.md) | Environment variables, leadership diagnostics, security, and deployment    |
| [Development](docs/development.md)                 | Build, tests, SQLx workflow, and container targets                         |
| [Testing](docs/testing.md)                         | Setup, suite selection, fault scenarios, cleanup, and troubleshooting      |
| [Benchmarks](docs/benchmarks.md)                   | Run CPU microbenchmarks with `make bench`                                  |
| [Measurements](docs/measurements.md)               | Run a local HTTP workload with PostgreSQL using `make bench-integration`   |
| [Architecture](docs/architecture.md)               | Election, in-memory scheduling, database fencing, delivery, and recovery   |

## License

[Apache License 2.0](LICENSE).
