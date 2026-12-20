# Architecture

Every CronFerry replica serves the authenticated API, participates in PostgreSQL leadership coordination, and executes queued HTTP work. Replicas share one PostgreSQL database and need no peer addresses, broker, shared cache, or persistent local volume. A replica uses a fresh node UUID on each boot and registers immediately in `scheduler_nodes`.

**Scheduling and delivery are separate decisions.** One PostgreSQL leadership grant authorizes scheduled inserts. Only the replica holding that grant loads the scheduling snapshot, owns the in-memory min-heap, and polls the configuration version. Every replica, including the master, claims and delivers durable executions.

## Normal scheduling and delivery

```mermaid
sequenceDiagram
    participant Admin as Admin API
    participant DB as PostgreSQL
    participant M as Master scheduler
    participant W as Worker on any replica
    participant T as HTTP target
    Admin->>DB: Write job and bump scheduler_state.version atomically
    M->>DB: Every 3 s: heartbeat node, renew or check leader row
    M->>DB: Every 5 s: poll scheduler_state.version
    M->>DB: REPEATABLE READ READ ONLY snapshot of enabled jobs and request config
    M->>M: Resolve H once per job version, compute first occurrence after promotion/effective time
    M->>DB: BEGIN, lock scheduler_leader FOR SHARE, verify node/epoch/fresh lease
    M->>DB: Lock job FOR NO KEY UPDATE, recheck version/enabled/deleted and lateness
    M->>DB: INSERT scheduled execution, ON CONFLICT DO NOTHING, COMMIT
    W->>DB: Claim pending execution with FOR UPDATE SKIP LOCKED
    W->>T: HTTP request with Idempotency-Key execution UUID
    T-->>W: HTTP status
    W->>DB: Persist outcome if claim token and lease still match
```

A configuration write updates the job and increments `scheduler_state.version` in one transaction only when something effectively changed. Each job also has a monotonically increasing `version` for snapshot and materialization checks. There are no persisted next-run cursors: scheduling progress lives only in the master's memory, so any promotion reconstructs future occurrences from the database.

The snapshot transaction reads the configuration version and all enabled, non-deleted jobs with their request configuration from a consistent view. A malformed or unschedulable row is skipped with a sanitized warning until corrected. A failed refresh keeps the last valid snapshot while the grant remains valid. Rebuilding the snapshot preserves logical due times, pending five-second backoff, and progress for unchanged `(job id, job version)` entries; a new or effectively changed version starts strictly after the later of the promotion timestamp and the job's `updated_at`. Nothing is written to jobs on a tick.

## Cron parsing and deterministic H

Google’s SRE chapter [Distributed Periodic Scheduling](https://sre.google/sre-book/distributed-periodic-scheduling/) inspired CronFerry’s use of hashing to spread jobs across a time window. For example, `H * * * * *` assigns each job a stable second within every minute based on its UUID.

One shared parser and resolver serves API validation, API `resolved_schedule`, and scheduling. Five fields mean zero seconds followed by minute, hour, day of month, month, and day of week. Six fields are second, minute, hour, day of month, month, and day of week. Other field counts, unsupported placeholder forms, impossible calendars, and unknown IANA zones are rejected. Cron evaluation uses `jiff` time zones: a nonexistent spring-forward local time moves to the next valid instant, and an ambiguous fall-back local time runs once at the first matching instant. Logical occurrence times are stored in UTC.

Uppercase `H` is accepted only as a whole field in seconds, minutes, and hours. `H/5`, ranges or lists containing `H`, lowercase `h`, and `H` in calendar fields are rejected. `H` resolves with standard XXH64 over the 16 raw UUID bytes in canonical order using fixed seeds `0`, `1`, and `2` for seconds, minutes, and hours, reduced modulo `60`, `60`, and `24` respectively. Field meaning determines the seed even in five-field syntax, where the first two fields are minutes and hours. A new job generates its real UUID v7 before resolution; edits reuse the existing ID. The original expression is stored and `resolved_schedule` preserves the field count.

## Leadership, lease timing, and fencing

`scheduler_leader` is a single row constrained to `id = 1`, seeded unowned with epoch `0` and an expired lease. `scheduler_nodes` tracks live replicas with a ten-second lease. Every replica runs a bounded coordination transaction every three seconds using PostgreSQL `clock_timestamp()`: it renews its node presence and checks or renews leadership. A normal follower reads the leader row without updating it. Any live candidate can atomically acquire an absent or expired grant; the acquisition locks and rechecks the row, increments `epoch` on every acquisition, and stores the exact `promoted_at` timestamp used for its cutoff. Renewal succeeds only for the matching node and epoch while the stored lease is still unexpired, so a delayed heartbeat cannot resurrect an expired grant.

Local leadership is published only after the transaction commits. Uncertain commits or renewal timeouts pause local scheduling until a later tick safely reconciles the stored grant. If the same valid grant is confirmed, its original cutoff and in-memory progress are preserved; a new epoch always cancels the old scheduler task and rebuilds from a fresh snapshot. Coordination failures log warnings and do not stop HTTP delivery or the API.

Every scheduled materialization transaction holds a shared row lock on `scheduler_leader` through commit. Promotion and renewal take conflicting row locks, giving two explicit lock orders:

- If the master's materialization holds the guard first, promotion waits until that short transaction commits, then the successor acquires a new epoch.
- If promotion commits first, the old master's transaction waits for the lock, then rechecks node ID, epoch, and unexpired lease with fresh database time and rolls back without inserting.

The job row is locked and rechecked under the same transaction. Statement and lock waits are bounded, and no PostgreSQL lock is held across heap work, snapshot loading, or HTTP calls. The materialization decision uses fresh database time after lock waits. Leadership-coordination and materialization transactions also set a transaction-local five-second `idle_in_transaction_session_timeout`: a client that pauses between statements while holding a leadership lock has its connection aborted below the ten-second lease bound, releasing the lock so a successor can promote.

## Takeover with a stale master

```mermaid
sequenceDiagram
    participant A as Master A (paused or partitioned)
    participant DB as PostgreSQL
    participant B as Successor B
    A->>DB: Last renewal (lease_until = T + 10 s, epoch 4)
    Note over A: Process pauses or loses database access
    B->>DB: Every 3 s: register presence, read leader row
    B->>DB: After T + 10 s: lock row FOR UPDATE, recheck clock_timestamp()
    DB-->>B: Acquire epoch 5, promoted_at = P, lease_until = P + 10 s
    B->>DB: Load snapshot, schedule strictly after P
    A->>DB: Resume and try guarded materialization with epoch 4
    DB-->>A: Shared lock wait ends, node/epoch/lease check fails
    A->>DB: ROLLBACK, no scheduled insert
    A->>DB: Next coordination observes successor and stops stale heap
    B->>DB: Insert first eligible future occurrence after P
```

On every promotion, including first startup, partial failover, and full restart, the new master computes existing jobs strictly after the stored `promoted_at`. It never backfills the gap. If a master dies at 09:59:59 and a successor promotes at 10:00:03, an unrecorded 10:00 occurrence is deliberately lost. Committed pending executions and retries survive because they live in `job_executions`; they are not replayed or discarded by promotion. Manual triggers remain available on any replica at any time.

## Lateness, retries, and snapshot reloads

While continuously leading, the master keeps a ten-second operational lateness tolerance distinct from the promotion cutoff. An occurrence at most ten seconds late is materialized once; beyond ten seconds it is skipped and the heap advances directly to the next future occurrence. After a confirmed insert, duplicate, or deliberate skip, the next occurrence is anchored at fresh database time so a delayed second-level schedule cannot loop through every elapsed second. For example, an active master processing the 10:00:01 occurrence at 10:00:04.2 inserts 10:00:01 once and advances to 10:00:05, deliberately omitting 10:00:02 through 10:00:04. The ten-second tolerance is not a guarantee that every intermediate second is delivered, and there is no backlog replay loop. A failed materialization preserves the logical scheduled time and defers only that job for five seconds, without blocking other jobs. Database unavailability pauses materialization for the backoff interval while coordination continues to heartbeat and reconcile.

Materialization concurrency is bounded to at most four in-flight transactions and to the pool capacity minus two connections, keeping connections available for coordination, claims, and heartbeats. A confirmed scheduled insert writes the job's request snapshot and logical UTC `scheduled_at` with a Rust-generated UUID v7 execution ID. The partial unique index on `(job_id, scheduled_at)` for scheduled executions provides deduplication after uncertain commits. Manual dispatches do not share that constraint.

## Long HTTP delivery and recovery

```mermaid
sequenceDiagram
    participant W as Worker A
    participant DB as PostgreSQL
    participant B as Worker B or new master
    participant T as Slow HTTP target
    W->>DB: Claim execution E with worker ID, token, lease
    W->>T: Send request with Idempotency-Key E
    loop Long request
        W->>DB: Renew lease every lease/4 while token and lease match
    end
    Note over W: SIGTERM or scale-in of another replica
    B->>DB: Claim poll sees no expired lease, so live claim remains owned
    T-->>W: HTTP status after slow processing
    W->>DB: Persist outcome only if token and lease still match
    alt Worker killed before completion
        B->>DB: Recover expired lease as unknown (lease_expired)
        Note over B: No automatic replay of uncertain request
    end
```

Leadership and delivery are independent. Losing the master grant cancels only in-memory scheduling; HTTP deliveries continue renewing their execution leases. Scaling in a replica that is not the claim owner does not steal a live claim. A graceful stop stops new claims and drains active work within the executor deadline; attempts still owned at the deadline become `interrupted` with reason `shutdown_deadline`. A dead worker's expired lease is recovered as `unknown` with reason `lease_expired`. Neither `unknown` nor `interrupted` is automatically replayed: inspect the destination's records and issue a fresh manual trigger if needed. Retries keep the same execution ID and idempotency key.

Each execution stores an immutable request snapshot. Editing a job cannot change already queued executions or retries. Responses never expose request secrets or response bodies. Workers validate and pin destination addresses on each attempt, cache clients by host and allowed addresses, disable redirects and proxies, and drain small response bodies within a bounded budget.

## Roles and visibility

A replica's role is derived from the database, never stored as a second flag. `GET /v1/nodes` runs one consistent query that returns live nodes and labels at most one valid grant holder `master`; all other live nodes are `worker`. During an election every live node may appear as a worker, which is valid. Node metadata includes hostname, PostgreSQL-observed client address, bound HTTP port, start time, lease expiry, and role; it never includes secrets. Replicas do not connect to each other using these addresses.

## Fresh database and shutdown

This is a pre-release replacement with one initial migration. There is no upgrade migration or runtime schema repair; recreate disposable databases before running the new schema. Cleanup removes expired node registrations in bounded batches and never deletes the `scheduler_leader` row or resets its epoch.

SIGINT or SIGTERM makes readiness unavailable, stops scheduling and new claims, and starts bounded API and worker drains. The scheduler releases only its matching grant and safely removes its own node; a stale withdrawal cannot clear a successor because release requires the matching node ID and epoch, and node deletion is guarded against a still-valid own grant. See [operations](operations.md) for configuration and diagnostics.
