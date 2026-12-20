# Try CronFerry locally

Run commands from the repository root. Use a disposable local PostgreSQL database, curl, and jq. Follow the [development setup](../../docs/development.md) first. Both nodes use the same `DATABASE_URL` from `.env`. The public demo key below is for loopback use only.

## 1. Start the HTTP test server

Start local PostgreSQL if needed, then leave this terminal open to see incoming requests.

```sh
docker compose up -d --wait postgres
make test-server
```

## 2. Start CronFerry

**Node 1** in a second terminal (any node may hold the master grant):

```sh
HTTP_HOST=127.0.0.1 HTTP_PORT=8080 CRON_ALLOWED_PRIVATE_HOSTS=localhost API_KEY=replace-with-a-random-secret-of-at-least-32-characters cargo run --locked -- serve
```

**Node 2** in another terminal (optional). Watch registration and leadership logs as it joins:

```sh
HTTP_HOST=127.0.0.1 HTTP_PORT=8081 CRON_ALLOWED_PRIVATE_HOSTS=localhost API_KEY=replace-with-a-random-secret-of-at-least-32-characters cargo run --locked -- serve
```

One live node is the scheduler master; both serve the API and deliver HTTP requests. Inspect roles with the single-line command below.

```sh
curl -fsS http://127.0.0.1:8080/v1/nodes -H 'x-api-key: replace-with-a-random-secret-of-at-least-32-characters' | jq .
```

## 3. Try the test server directly

Use one client terminal for the rest of the walkthrough. Expect 200, 400, and a two-second wait followed by 200.

```sh
curl -i http://localhost:9090/status/200
curl -i http://localhost:9090/status/400
curl -i http://localhost:9090/delay/2
```

## 4. Create four jobs

Set up the client once. Only CronFerry receives the admin key. Each create command saves the job ID for later.

```sh
JOBS=http://127.0.0.1:8080/v1/jobs
AUTH='x-api-key: replace-with-a-random-secret-of-at-least-32-characters'
```

**Same schedule, separate jobs.** Every minute, the fast job calls `/status/200` and the slow job calls `/delay/5`. Each job owns one HTTP request; either node can deliver either execution, and multiple jobs may share schedules, URLs, or resolved `H` values.

```sh
FAST=$(curl -fsS "$JOBS" -H "$AUTH" -H 'Content-Type: application/json' -d '{"name":"demo-fast","schedule":"* * * * *","timezone":"UTC","url":"http://localhost:9090/status/200","method":"POST","timeout_seconds":10,"max_attempts":1,"retry_backoff_seconds":0}' | jq -er .id)
SLOW=$(curl -fsS "$JOBS" -H "$AUTH" -H 'Content-Type: application/json' -d '{"name":"demo-slow","schedule":"* * * * *","timezone":"UTC","url":"http://localhost:9090/delay/5","method":"POST","timeout_seconds":10,"max_attempts":1,"retry_backoff_seconds":0}' | jq -er .id)
```

**Retry.** Every five minutes the target responds 503 twice, then 200. All three attempts share one execution ID and idempotency key.

```sh
RETRY=$(curl -fsS "$JOBS" -H "$AUTH" -H 'Content-Type: application/json' -d '{"name":"demo-retry","schedule":"*/5 * * * *","timezone":"UTC","url":"http://localhost:9090/fail-first/2","method":"POST","timeout_seconds":10,"max_attempts":3,"retry_backoff_seconds":2}' | jq -er .id)
```

**Failure with a deterministic `H` schedule.** Once per minute at the second resolved from its UUID, the target returns 400. The job permits one attempt. The fast and slow jobs above keep identical five-field schedules; this job uses six fields with an uppercase `H` whole-field placeholder.

```sh
FAIL=$(curl -fsS "$JOBS" -H "$AUTH" -H 'Content-Type: application/json' -d '{"name":"demo-failure","schedule":"H * * * * *","timezone":"UTC","url":"http://localhost:9090/status/400","method":"POST","timeout_seconds":10,"max_attempts":1,"retry_backoff_seconds":0}' | jq -er .id)
```

Inspect the stored expression and its resolved decimal form:

```sh
curl -fsS -H "$AUTH" "$JOBS/$FAIL" | jq '{schedule, resolved_schedule}'
```

`H * * * * *` runs once per minute at a stable second for this job ID. `H` collisions between jobs are allowed, and recreating the job gives it a new UUID and possibly a different second.

## 5. Run now and inspect deliveries

Manual triggers work on any replica, including workers that do not hold leadership. To send commands through node 2, optionally run `JOBS=http://127.0.0.1:8081/v1/jobs`. A trigger queues one fresh execution per active job without moving cron progress. Expect `202 Accepted` and one queued execution for each job.

```sh
curl -i -X POST -H "$AUTH" "$JOBS/$FAST/trigger"
curl -i -X POST -H "$AUTH" "$JOBS/$SLOW/trigger"
curl -i -X POST -H "$AUTH" "$JOBS/$RETRY/trigger"
curl -i -X POST -H "$AUTH" "$JOBS/$FAIL/trigger"
```

Wait a few seconds and compare CronFerry history with requests received on port 9090. Look for the same key on all three retry attempts. Stats include direct requests and scheduled deliveries too.

```sh
curl -fsS -H "$AUTH" "$JOBS/$FAST/executions" | jq .
curl -fsS -H "$AUTH" "$JOBS/$SLOW/executions" | jq .
curl -fsS -H "$AUTH" "$JOBS/$RETRY/executions" | jq .
curl -fsS -H "$AUTH" "$JOBS/$FAIL/executions" | jq .
curl -fsS http://localhost:9090/requests | jq .
curl -fsS http://localhost:9090/stats | jq .
```

## 6. Optional failover exercise

Identify the current master and its port from either node:

```sh
curl -fsS http://127.0.0.1:8080/v1/nodes -H "$AUTH" | jq -r '.items[] | "\(.http_port) \(.role) \(.lease_until)"'
```

Find the row with role `master` and stop the process listening on its `http_port`. Use Ctrl+C (or `kill -TERM <pid>`) for a graceful release, or `kill -KILL <pid>` to simulate a crash. With a graceful stop the matching grant and node are released promptly, but `/v1/nodes` can briefly show only workers until the survivor's next coordination tick promotes it. After a crash the old grant can remain live until its ten-second lease expires; the survivor may also show only `worker` during the election. The survivor's next scheduled run starts strictly after its new promotion timestamp, so occurrences in the gap are skipped rather than backfilled. See [takeover with a stale master](../../docs/architecture.md#takeover-with-a-stale-master).

Switch the client base URL and `JOBS` to the surviving port (use `8081` if you stopped `8080`, or `8080` if you stopped `8081`):

```sh
SURVIVOR=http://127.0.0.1:8081
JOBS=$SURVIVOR/v1/jobs
```

Check the surviving node's role (repeat after a moment if it is still `worker`):

```sh
curl -fsS "$SURVIVOR/v1/nodes" -H "$AUTH" | jq '.items[] | {http_port, role, lease_until}'
```

Wait for the next minute boundary, then inspect scheduled history for a future execution and verify the new master is progressing:

```sh
curl -fsS -H "$AUTH" "$JOBS/$FAST/executions" | jq '.items[:3] | map({scheduled_at, status, trigger_kind})'
```

## 7. Clean up

Delete the demo jobs before repeating the walkthrough. If you lost the IDs, find them by name in the paginated list: `curl -fsS -H "$AUTH" "$JOBS?limit=100" | jq '.items[] | select(.name | startswith("demo-"))'`.

```sh
curl -i -X DELETE -H "$AUTH" "$JOBS/${FAST:?missing fast ID}"
curl -i -X DELETE -H "$AUTH" "$JOBS/${SLOW:?missing slow ID}"
curl -i -X DELETE -H "$AUTH" "$JOBS/${RETRY:?missing retry ID}"
curl -i -X DELETE -H "$AUTH" "$JOBS/${FAIL:?missing failure ID}"
```

Let queued deliveries finish. Stop the surviving node and the test server with Ctrl+C. Restarting the test server clears its in-memory history. These cleanup commands work unchanged whichever node survived because `$JOBS` points at the surviving port; the stopped node does not need to be running.

## Test routes

| Route | Behavior |
| --- | --- |
| `GET /health` | Return `200` without changing counters. |
| `GET` or `POST /status/{code}` | Return a validated final HTTP status in `200..=599`. `204`, `205`, and `304` have empty bodies. |
| `GET` or `POST /delay/{seconds}?status=200` | Sleep asynchronously for `0..=3600` seconds, then return the selected status (`200..=599`). Other requests are not blocked. |
| `POST /fail-first/{n}?status=503` | Require `Idempotency-Key`; return the failure status in `400..=599` for the first `n` arrivals of that key (`n` in `0..=1000`), then return `200`. Counter updates are atomic under one lock. |
| `POST /hold/{id}` | Record arrival, then wait for release up to 60 seconds (`200`), then `408`. Duplicate active ID returns `409`; at most 64 waits may be active (`429` for excess). Invalid IDs return `400`. |
| `POST /release/{id}` | Release an active hold with `200`. Missing, already released, timed out, or cancelled IDs return `404`. IDs may be reused after they leave the waiting state. |
| `GET /requests` | Return retained delivery events in chronological order, including in-flight events. Control traffic is not included. |
| `GET /requests/{key}` | Return retained events for that exact `Idempotency-Key`; an unknown key returns `[]`. |
| `GET /stats` | Return total `arrivals`, current `in_flight`, tracked `unique_keys`, cumulative `repeated_requests`, and cumulative `completed_status_counts` keyed by status code. |
| `DELETE /requests` | Clear events, keys, counters, and sequence numbers with `200` only when nothing is in flight or waiting; otherwise return `409` without changing state. |
