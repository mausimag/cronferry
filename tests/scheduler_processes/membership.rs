use std::time::Duration;

use serde_json::{Value, json};
use sqlx::{PgPool, types::Uuid};

use crate::common::{
    API_KEY, ObservationSink, insert_job, live_node_roles, live_nodes, response_json,
    spawn_replica, valid_leader, wait_for_api_base, wait_for_leader, wait_for_registered_node,
};

async fn wait_for_live_count(pool: &PgPool, expected: usize, timeout: Duration) -> Vec<Uuid> {
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        let nodes = live_nodes(pool).await;
        if nodes.len() == expected {
            return nodes;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {expected} live nodes, saw {nodes:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn single_replica_schedules_and_delivers(pool: PgPool) {
    let sink = ObservationSink::start().await;
    let replica = spawn_replica(
        &crate::common::database_url_for(
            &std::env::var("DATABASE_URL").unwrap(),
            &crate::common::current_database(&pool).await,
        ),
        "single",
        &[],
    );
    let node_id = wait_for_registered_node(&replica, Duration::from_secs(5)).await;
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    assert_eq!(leader.node_id, node_id);

    let job_id = insert_job(
        &pool,
        "single-job",
        "* * * * * *",
        &format!("{}/single", sink.base_url),
    )
    .await;
    let observations = sink.wait_for_at_least(1, Duration::from_secs(8)).await;
    let execution_id = observations[0].key;
    assert_eq!(observations[0].path, "/single");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT status, trigger_kind FROM job_executions WHERE id = $1 AND job_id = $2",
        )
        .bind(execution_id)
        .bind(job_id)
        .fetch_optional(&pool)
        .await
        .unwrap();
        if let Some((status, trigger_kind)) = row
            && status == "succeeded"
        {
            assert_eq!(trigger_kind, "scheduled");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduled execution did not succeed"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let scheduled_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT scheduled_at FROM job_executions WHERE id = $1")
            .bind(execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(scheduled_at > leader.promoted_at);
    assert_eq!(
        live_node_roles(&pool).await,
        vec![(node_id, "master".to_owned())]
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn three_starters_converge_and_slow_fourth_does_not_interrupt(pool: PgPool) {
    let database_url = crate::common::database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &crate::common::current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let first = spawn_replica(&database_url, "starter-a", &[]);
    let second = spawn_replica(&database_url, "starter-b", &[]);
    let third = spawn_replica(&database_url, "starter-c", &[]);

    let node_ids = vec![
        wait_for_registered_node(&first, Duration::from_secs(5)).await,
        wait_for_registered_node(&second, Duration::from_secs(5)).await,
        wait_for_registered_node(&third, Duration::from_secs(5)).await,
    ];
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    let live = wait_for_live_count(&pool, 3, Duration::from_secs(5)).await;
    assert_eq!(live, {
        let mut expected = node_ids.clone();
        expected.sort_unstable();
        expected
    });
    let roles = live_node_roles(&pool).await;
    assert_eq!(
        roles
            .iter()
            .filter(|(_, role)| role == "master")
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        vec![leader.node_id]
    );
    assert_eq!(roles.iter().filter(|(_, role)| role == "worker").count(), 2);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let acquisitions: usize = [&first, &second, &third]
        .into_iter()
        .map(|process| {
            crate::common::parsed_logs(process)
                .into_iter()
                .filter(|value| {
                    crate::common::log_message(value) == "Scheduler leadership acquired"
                })
                .count()
        })
        .sum();
    assert_eq!(acquisitions, 1);

    let _job_id = insert_job(
        &pool,
        "slow-join-job",
        "* * * * * *",
        &format!("{}/slow-join", sink.base_url),
    )
    .await;
    sink.wait_for_at_least(1, Duration::from_secs(8)).await;
    let before_join = sink.observations().len();

    sqlx::query(
        "CREATE FUNCTION delay_slow_node() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.hostname = 'slow-fourth' THEN
                 PERFORM pg_sleep(0.5);
             END IF;
             RETURN NEW;
         END;
         $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER delay_slow_node_trigger
         BEFORE INSERT OR UPDATE ON scheduler_nodes
         FOR EACH ROW EXECUTE FUNCTION delay_slow_node()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let fourth = spawn_replica(
        &database_url,
        "slow-fourth",
        &[("SCHEDULER_NODE_HOSTNAME", "slow-fourth")],
    );
    let fourth_id = wait_for_registered_node(&fourth, Duration::from_secs(5)).await;
    wait_for_live_count(&pool, 4, Duration::from_secs(5)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        if sink.observations().len() > before_join {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduling did not continue after slow fourth joined"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let current_leader = valid_leader(&pool).await.expect("leader remains valid");
    assert_eq!(current_leader.node_id, leader.node_id);
    assert_eq!(current_leader.epoch, leader.epoch);
    assert_eq!(current_leader.promoted_at, leader.promoted_at);
    let roles = live_node_roles(&pool).await;
    assert!(
        roles
            .iter()
            .any(|(id, role)| *id == fourth_id && role == "worker")
    );
    assert_eq!(roles.iter().filter(|(_, role)| role == "master").count(), 1);

    let observations = sink.observations();
    let unique: std::collections::HashSet<Uuid> = observations
        .iter()
        .map(|observation| observation.key)
        .collect();
    assert_eq!(unique.len(), observations.len());

    let _ = (first, second, third, fourth, leader);
}

async fn api_request(
    client: &reqwest::Client,
    base: &str,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> reqwest::Response {
    let mut request = client
        .request(method, format!("{base}{path}"))
        .header("x-api-key", API_KEY);
    if let Some(body) = body {
        request = request
            .header("content-type", "application/json")
            .body(body.to_string());
    }
    request.send().await.unwrap()
}

#[sqlx::test(migrations = "./migrations")]
async fn api_crud_roles_and_manual_triggers_work_on_worker(pool: PgPool) {
    let database_url = crate::common::database_url_for(
        &std::env::var("DATABASE_URL").unwrap(),
        &crate::common::current_database(&pool).await,
    );
    let sink = ObservationSink::start().await;
    let first = spawn_replica(&database_url, "api-a", &[]);
    let second = spawn_replica(&database_url, "api-b", &[]);
    let first_node = wait_for_registered_node(&first, Duration::from_secs(5)).await;
    let second_node = wait_for_registered_node(&second, Duration::from_secs(5)).await;
    let first_base = wait_for_api_base(&first, Duration::from_secs(5)).await;
    let second_base = wait_for_api_base(&second, Duration::from_secs(5)).await;
    let leader = wait_for_leader(&pool, Duration::from_secs(5)).await;
    wait_for_live_count(&pool, 2, Duration::from_secs(5)).await;

    let (master_base, worker_base, worker_node) = if leader.node_id == first_node {
        (&first_base, &second_base, second_node)
    } else if leader.node_id == second_node {
        (&second_base, &first_base, first_node)
    } else {
        panic!("leader node must be one of the live replicas");
    };
    assert_ne!(leader.node_id, worker_node);

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{worker_base}/v1/nodes"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    let nodes: Value = response_json(
        api_request(
            &client,
            worker_base,
            reqwest::Method::GET,
            "/v1/nodes",
            None,
        )
        .await,
    )
    .await;
    assert_eq!(nodes["count"], 2);
    let roles: Vec<&str> = nodes["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles.iter().filter(|role| **role == "master").count(), 1);
    assert_eq!(roles.iter().filter(|role| **role == "worker").count(), 1);

    let input = json!({
        "name": "cross-replica-job",
        "schedule": "0 0 0 1 1 *",
        "timezone": "UTC",
        "url": format!("{}/first", sink.base_url),
        "method": "POST",
        "timeout_seconds": 5,
        "max_attempts": 1,
        "retry_backoff_seconds": 0
    });
    let response = api_request(
        &client,
        master_base,
        reqwest::Method::POST,
        "/v1/jobs",
        Some(input.clone()),
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let id = Uuid::parse_str(response_json(response).await["id"].as_str().unwrap()).unwrap();

    let detail: Value = response_json(
        api_request(
            &client,
            worker_base,
            reqwest::Method::GET,
            &format!("/v1/jobs/{id}"),
            None,
        )
        .await,
    )
    .await;
    assert_eq!(detail["schedule"], "0 0 0 1 1 *");
    assert_eq!(detail["resolved_schedule"], "0 0 0 1 1 *");
    assert!(detail.get("next_run_at").is_none());

    let response = api_request(
        &client,
        worker_base,
        reqwest::Method::POST,
        &format!("/v1/jobs/{id}/trigger"),
        None,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);

    let mut updated = input.clone();
    updated["url"] = json!(format!("{}/second", sink.base_url));
    let response = api_request(
        &client,
        master_base,
        reqwest::Method::PUT,
        &format!("/v1/jobs/{id}"),
        Some(updated),
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);

    let first_execution: (Uuid, Value) = sqlx::query_as(
        "SELECT id, request_config FROM job_executions
         WHERE job_id = $1 AND trigger_kind = 'manual'
         ORDER BY created_at, id LIMIT 1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        first_execution.1["url"].as_str().unwrap(),
        format!("{}/first", sink.base_url)
    );

    let response = api_request(
        &client,
        worker_base,
        reqwest::Method::POST,
        &format!("/v1/jobs/{id}/trigger"),
        None,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let executions: Vec<(Uuid, Value)> = sqlx::query_as(
        "SELECT id, request_config FROM job_executions
         WHERE job_id = $1 ORDER BY created_at, id",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(executions.len(), 2);
    assert_ne!(executions[0].0, executions[1].0);
    assert_eq!(
        executions[1].1["url"].as_str().unwrap(),
        format!("{}/second", sink.base_url)
    );

    let observations = sink.wait_for_count(2, Duration::from_secs(5)).await;
    let keys: std::collections::HashSet<Uuid> = observations
        .iter()
        .map(|observation| observation.key)
        .collect();
    assert_eq!(keys.len(), 2);
    let paths: std::collections::HashSet<&str> = observations
        .iter()
        .map(|observation| observation.path.as_str())
        .collect();
    assert_eq!(paths, ["/first", "/second"].into_iter().collect());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let succeeded: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM job_executions WHERE job_id = $1 AND status = 'succeeded'",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        if succeeded == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "manual executions did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let second_input = json!({
        "name": "cross-replica-job-two",
        "schedule": "0 0 0 1 1 *",
        "timezone": "UTC",
        "url": format!("{}/second", sink.base_url),
        "method": "POST"
    });
    let response = api_request(
        &client,
        master_base,
        reqwest::Method::POST,
        "/v1/jobs",
        Some(second_input),
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let second_id = Uuid::parse_str(response_json(response).await["id"].as_str().unwrap()).unwrap();
    assert_ne!(second_id, id);

    let response = api_request(
        &client,
        worker_base,
        reqwest::Method::DELETE,
        &format!("/v1/jobs/{id}"),
        None,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    let response = api_request(
        &client,
        master_base,
        reqwest::Method::GET,
        &format!("/v1/jobs/{id}"),
        None,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
    let response = api_request(
        &client,
        worker_base,
        reqwest::Method::POST,
        &format!("/v1/jobs/{id}/trigger"),
        None,
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);

    let _ = (leader, first_node, second_node);
}

pub(crate) mod measurement {
    use std::{
        collections::{HashMap, HashSet},
        str::FromStr,
        time::{Duration, Instant},
    };

    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};
    use sqlx::{PgPool, types::Uuid};

    use crate::common::{
        LoggedProcess, ObservationSink, cron_at, current_database, database_url_for, live_nodes,
        log_field_u64, log_message, parsed_logs, spawn_replica, wait_for_leader,
        wait_for_registered_node, whole_second,
    };

    struct BenchConfig {
        label: String,
        replicas: usize,
        jobs: usize,
        spread_ms: i64,
        idle: bool,
        timeout: Duration,
        idle_ms: u64,
        lead_ms: u64,
        pool_max: u32,
        executor_concurrency: usize,
    }

    fn env_value(name: &str) -> Option<String> {
        std::env::var(name).ok()
    }

    fn env_parse<T: FromStr>(name: &str, default: T) -> T {
        match env_value(name) {
            Some(raw) => raw
                .parse()
                .unwrap_or_else(|_| panic!("{name} has an invalid value: {raw}")),
            None => default,
        }
    }

    fn env_flag(name: &str) -> bool {
        matches!(
            env_value(name).as_deref(),
            Some("1" | "true" | "TRUE" | "yes" | "YES")
        )
    }

    impl BenchConfig {
        fn from_env() -> Self {
            let replicas = env_parse("BENCH_REPLICAS", 1usize);
            let jobs = env_parse("BENCH_JOBS", 20usize);
            let spread_ms = env_parse("BENCH_SPREAD_MS", 0i64);
            let idle = env_flag("BENCH_IDLE");
            assert!(replicas >= 1, "BENCH_REPLICAS must be at least 1");
            assert!(jobs >= 1, "BENCH_JOBS must be at least 1");
            assert!(spread_ms >= 0, "BENCH_SPREAD_MS must be non-negative");
            let default_timeout = ((spread_ms / 1000).max(0) + 45).max(30) as u64;
            let timeout = env_parse("BENCH_TIMEOUT_SECONDS", default_timeout);
            let idle_ms = env_parse("BENCH_IDLE_MS", 3000u64);
            let lead_ms = env_parse("BENCH_LEAD_MS", 8000u64);
            let pool_max = env_parse("BENCH_POOL", 10u32);
            let executor_concurrency = env_parse("BENCH_EXECUTOR_CONCURRENCY", 32usize);
            let scenario = if idle {
                "idle"
            } else if spread_ms > 0 {
                "spread"
            } else {
                "burst"
            };
            let label = env_value("BENCH_LABEL")
                .unwrap_or_else(|| format!("{scenario}-jobs{jobs}-r{replicas}-spread{spread_ms}"));

            Self {
                label,
                replicas,
                jobs,
                spread_ms,
                idle,
                timeout: Duration::from_secs(timeout),
                idle_ms,
                lead_ms,
                pool_max,
                executor_concurrency,
            }
        }
    }

    fn bench_job_id(index: usize) -> Uuid {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&0x018f_0000_0000_7000u64.to_be_bytes());
        bytes[8..].copy_from_slice(&(0x8000_0000_0000_0000u64 + index as u64).to_be_bytes());
        Uuid::from_bytes(bytes)
    }

    struct ExpectedJob {
        id: Uuid,
        scheduled_at: DateTime<Utc>,
        path: String,
    }

    type ExecutionRow = (
        Uuid,
        Uuid,
        DateTime<Utc>,
        String,
        Option<DateTime<Utc>>,
        DateTime<Utc>,
    );

    async fn wait_for_snapshot_visibility(
        processes: &[LoggedProcess],
        jobs: usize,
        timeout: Duration,
    ) {
        let deadline = Instant::now() + timeout;
        loop {
            let visible = processes.iter().any(|process| {
                parsed_logs(process).iter().any(|value| {
                    log_message(value) == "Schedule snapshot loaded"
                        && log_field_u64(value, "jobs") == Some(jobs as u64)
                })
            });
            if visible {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "snapshot with {jobs} jobs did not become visible"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_for_live_replicas(pool: &PgPool, replicas: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if live_nodes(pool).await.len() == replicas {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "expected {replicas} live replicas"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn insert_fixture(
        pool: &PgPool,
        config: &BenchConfig,
        base: DateTime<Utc>,
        sink_base: &str,
    ) -> Vec<ExpectedJob> {
        let mut ids = Vec::with_capacity(config.jobs);
        let mut names = Vec::with_capacity(config.jobs);
        let mut schedules = Vec::with_capacity(config.jobs);
        let mut urls = Vec::with_capacity(config.jobs);
        let mut expected = Vec::with_capacity(config.jobs);
        let last_index = config.jobs.saturating_sub(1).max(1) as i128;

        for index in 0..config.jobs {
            let id = bench_job_id(index);
            let name = format!("bench-{index:05}");
            let path = format!("/j/{name}");
            let url = format!("{sink_base}{path}");
            let target = if config.idle {
                base + chrono::Duration::hours(24)
            } else if config.spread_ms > 0 && config.jobs > 1 {
                let offset_ms = (index as i128 * i128::from(config.spread_ms) / last_index) as i64;
                whole_second(base + chrono::Duration::milliseconds(offset_ms))
            } else {
                base
            };
            let schedule = cron_at(target);
            ids.push(id);
            names.push(name);
            schedules.push(schedule);
            urls.push(url);
            expected.push(ExpectedJob {
                id,
                scheduled_at: target,
                path,
            });
        }

        let mut tx = pool.begin().await.unwrap();
        for start in (0..config.jobs).step_by(1000) {
            let end = (start + 1000).min(config.jobs);
            sqlx::query(
                "INSERT INTO jobs (id, name, schedule, timezone, url)
                 SELECT id, name, schedule, 'UTC', url
                 FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[])
                      AS input(id, name, schedule, url)",
            )
            .bind(&ids[start..end])
            .bind(&names[start..end])
            .bind(&schedules[start..end])
            .bind(&urls[start..end])
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE scheduler_state SET version = version + 1 WHERE id = 1")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        expected
    }

    fn percentile(values: &[f64], percentile: f64) -> Option<f64> {
        if values.is_empty() {
            return None;
        }
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let index = ((sorted.len() - 1) as f64 * percentile).round() as usize;
        Some(sorted[index])
    }

    fn latency_summary(values: &[f64]) -> Value {
        json!({
            "p50_ms": percentile(values, 0.50),
            "p95_ms": percentile(values, 0.95),
            "max_ms": values.iter().copied().reduce(f64::max),
        })
    }

    fn rss_mib(pid: u32) -> f64 {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
        status
            .lines()
            .find_map(|line| {
                line.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse::<f64>()
                    .ok()
            })
            .map(|kib| kib / 1024.0)
            .unwrap_or(0.0)
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore]
    async fn dispatch_workload(pool: PgPool) {
        let config = BenchConfig::from_env();
        let database_url = database_url_for(
            &std::env::var("DATABASE_URL").unwrap(),
            &current_database(&pool).await,
        );
        let sink = ObservationSink::start().await;
        let pool_max = config.pool_max.to_string();
        let concurrency = config.executor_concurrency.to_string();
        let replicas: Vec<LoggedProcess> = (0..config.replicas)
            .map(|index| {
                spawn_replica(
                    &database_url,
                    &format!("{}-r{index}", config.label),
                    &[
                        ("DATABASE_MAX_CONNECTIONS", pool_max.as_str()),
                        ("EXECUTOR_MAX_CONCURRENCY", concurrency.as_str()),
                    ],
                )
            })
            .collect();
        for replica in &replicas {
            wait_for_registered_node(replica, config.timeout).await;
        }
        wait_for_live_replicas(&pool, config.replicas, config.timeout).await;
        let leader = wait_for_leader(&pool, config.timeout).await;

        let base = whole_second(Utc::now() + chrono::Duration::milliseconds(config.lead_ms as i64));
        assert!(base > leader.promoted_at);
        let expected = insert_fixture(&pool, &config, base, &sink.base_url).await;
        wait_for_snapshot_visibility(&replicas, config.jobs, config.timeout).await;

        if config.idle {
            tokio::time::sleep(Duration::from_millis(config.idle_ms)).await;
            let executions: i64 = sqlx::query_scalar("SELECT count(*) FROM job_executions")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(executions, 0, "idle schedules must not execute");
            assert!(sink.observations().is_empty());
            let rss: f64 = replicas.iter().map(|replica| rss_mib(replica.pid())).sum();
            let result = json!({
                "label": config.label,
                "config": {
                    "jobs": config.jobs,
                    "replicas": config.replicas,
                    "spread_ms": config.spread_ms,
                    "idle": true,
                },
                "expected": 0,
                "scheduled_rows": 0,
                "sink_requests": 0,
                "status_counts": {},
                "skipped": 0,
                "missing": 0,
                "duplicates": 0,
                "unexpected": 0,
                "sink_duplicates": 0,
                "sink_wrong_path": 0,
                "sink_missing_for_success": 0,
                "sink_unexpected": 0,
                "scheduling": latency_summary(&[]),
                "completion": latency_summary(&[]),
                "throughput": {"scheduled_rows_per_second": null},
                "process": {"rss_sum_mib": rss},
                "time_ms": 0,
            });
            println!("BENCH_RESULT {}", result);
            return;
        }

        let deadline = Instant::now() + config.timeout;
        loop {
            let rows: Vec<ExecutionRow> = sqlx::query_as(
                "SELECT id, job_id, scheduled_at, status, finished_at, created_at
                     FROM job_executions WHERE trigger_kind = 'scheduled'",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            let observations = sink.observations();
            if rows.len() == config.jobs
                && rows.iter().all(|row| row.3 == "succeeded")
                && observations.len() == config.jobs
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "benchmark did not settle: rows={} observations={}",
                rows.len(),
                observations.len()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let rows: Vec<ExecutionRow> = sqlx::query_as(
            "SELECT id, job_id, scheduled_at, status, finished_at, created_at
                 FROM job_executions WHERE trigger_kind = 'scheduled'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let expected_by_job: HashMap<Uuid, (DateTime<Utc>, String)> = expected
            .iter()
            .map(|job| (job.id, (job.scheduled_at, job.path.clone())))
            .collect();
        let mut matched = HashSet::new();
        let mut execution_paths: HashMap<Uuid, String> = HashMap::new();
        let mut status_counts: HashMap<String, usize> = HashMap::new();
        let mut scheduling = Vec::new();
        let mut completion = Vec::new();
        let mut duplicates = 0usize;
        let mut unexpected = 0usize;
        let mut earliest_scheduled = None;
        let mut latest_finished = None;

        for (execution_id, job_id, scheduled_at, status, finished_at, created_at) in &rows {
            *status_counts.entry(status.clone()).or_default() += 1;
            if let Some((expected_at, path)) = expected_by_job.get(job_id)
                && expected_at == scheduled_at
            {
                execution_paths.insert(*execution_id, path.clone());
                if !matched.insert(*job_id) {
                    duplicates += 1;
                }
            } else {
                unexpected += 1;
            }
            scheduling.push((*created_at - *scheduled_at).num_milliseconds() as f64);
            let finished = finished_at.unwrap_or(*created_at);
            completion.push((finished - *scheduled_at).num_milliseconds() as f64);
            earliest_scheduled = Some(match earliest_scheduled {
                Some(current) if current < *scheduled_at => current,
                _ => *scheduled_at,
            });
            latest_finished = Some(match latest_finished {
                Some(current) if current > finished => current,
                _ => finished,
            });
        }
        let missing = expected.len().saturating_sub(matched.len());

        let observations = sink.observations();
        let sink_requests = observations.len();
        let mut observed_counts: HashMap<Uuid, usize> = HashMap::new();
        let mut sink_wrong_path = 0usize;
        let mut sink_unexpected = 0usize;
        for observation in &observations {
            *observed_counts.entry(observation.key).or_default() += 1;
            match execution_paths.get(&observation.key) {
                Some(path) if path == &observation.path => {}
                Some(_) => sink_wrong_path += 1,
                None => sink_unexpected += 1,
            }
        }
        let sink_duplicates = observed_counts
            .values()
            .map(|count| count.saturating_sub(1))
            .sum::<usize>();
        let sink_missing_for_success = rows
            .iter()
            .filter(|row| row.3 == "succeeded" && !observed_counts.contains_key(&row.0))
            .count();

        let elapsed_ms = match (earliest_scheduled, latest_finished) {
            (Some(start), Some(end)) => (end - start).num_milliseconds().max(1) as f64,
            _ => 1.0,
        };
        let throughput = rows.len() as f64 / (elapsed_ms / 1000.0);
        let rss: f64 = replicas.iter().map(|replica| rss_mib(replica.pid())).sum();

        let result = json!({
            "label": config.label,
            "config": {
                "jobs": config.jobs,
                "replicas": config.replicas,
                "spread_ms": config.spread_ms,
                "idle": false,
            },
            "expected": config.jobs,
            "scheduled_rows": rows.len(),
            "sink_requests": sink_requests,
            "status_counts": status_counts,
            "skipped": missing,
            "missing": missing,
            "duplicates": duplicates,
            "unexpected": unexpected,
            "sink_duplicates": sink_duplicates,
            "sink_wrong_path": sink_wrong_path,
            "sink_missing_for_success": sink_missing_for_success,
            "sink_unexpected": sink_unexpected,
            "scheduling": latency_summary(&scheduling),
            "completion": latency_summary(&completion),
            "throughput": {"scheduled_rows_per_second": throughput},
            "process": {"rss_sum_mib": rss},
            "time_ms": elapsed_ms,
        });
        println!("BENCH_RESULT {}", result);

        assert_eq!(rows.len(), config.jobs, "scheduled row count must match");
        assert_eq!(missing, 0, "missing or skipped occurrences");
        assert_eq!(duplicates, 0, "duplicate occurrences");
        assert_eq!(unexpected, 0, "unexpected occurrences");
        assert_eq!(
            status_counts.get("succeeded"),
            Some(&config.jobs),
            "all occurrences must succeed"
        );
        assert_eq!(sink_requests, config.jobs, "receiver request count");
        assert_eq!(sink_duplicates, 0, "receiver duplicate keys");
        assert_eq!(sink_wrong_path, 0, "receiver wrong paths");
        assert_eq!(sink_unexpected, 0, "receiver unexpected keys");
        assert_eq!(
            sink_missing_for_success, 0,
            "successful executions missing receiver observation"
        );
    }
}
