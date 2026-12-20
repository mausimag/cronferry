use std::{
    env,
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use cronferry::{api, config, db, executor, scheduler, telemetry};
use tokio::net::TcpListener;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();

    match env::args().nth(1).as_deref() {
        None | Some("serve") => serve().await,
        Some("migrate") => migrate().await,
        Some("--help") | Some("-h") | Some("help") => {
            println!(concat!(
                "CronFerry\n\nUsage: cronferry [serve|migrate]\n\nCommands:\n",
                "  serve     Start the API, scheduler and executor (default)\n",
                "  migrate   Apply embedded database migrations and exit",
            ));
            Ok(())
        }
        Some(command) => Err(format!("unknown command `{command}`; use `cronferry --help`").into()),
    }
}

async fn migrate() -> Result<(), Box<dyn Error>> {
    let database_url = env::var("DATABASE_URL")?;
    let max_connections = env::var("DATABASE_MAX_CONNECTIONS")
        .unwrap_or_else(|_| "10".into())
        .parse::<u32>()?;

    if max_connections == 0 {
        return Err("DATABASE_MAX_CONNECTIONS must be greater than zero".into());
    }

    let pool = db::connect(&database_url, max_connections).await?;
    db::migrate(&pool).await?;
    pool.close().await;

    println!("Database migrations applied successfully");
    Ok(())
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let config = config::Config::from_env()?;
    let http_drain_timeout = env::var("HTTP_DRAIN_TIMEOUT_SECONDS")
        .unwrap_or_else(|_| "30".into())
        .parse::<u64>()?;

    if !(1..=300).contains(&http_drain_timeout) {
        return Err("HTTP_DRAIN_TIMEOUT_SECONDS must be between 1 and 300".into());
    }

    let membership = scheduler::leadership::Membership::new(Default::default());
    let telemetry = telemetry::TelemetryRuntime::initialize(membership.node_id())?;

    if config.executor.allows_all_private_hosts() {
        tracing::warn!(
            "CRON_ALLOWED_PRIVATE_HOSTS=* allows all private and loopback hosts; unsafe for untrusted environments"
        );
    }

    let pool = db::connect(&config.database_url, config.database_max_connections).await?;
    db::migrate(&pool).await?;
    let version = db::scheduler_version(&pool).await?;
    info!(
        scheduler_version = version,
        "Database connected and migrations applied"
    );

    let listener = TcpListener::bind(config.address).await?;
    let address = listener.local_addr()?;
    let draining = Arc::new(AtomicBool::new(false));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let app = api::router_with_lifecycle(
        pool.clone(),
        config.api_key.clone(),
        draining.clone(),
        shutdown_rx.clone(),
        Duration::from_secs(http_drain_timeout),
    );

    let scheduler_pool = pool.clone();
    let scheduler_shutdown = shutdown_rx.clone();
    let mut scheduler_task = tokio::spawn(async move {
        scheduler::leadership::run(
            scheduler_pool,
            scheduler_shutdown,
            membership.with_http_port(address.port()),
        )
        .await;
    });
    let executor_task = tokio::spawn(executor::run(pool.clone(), shutdown_rx, config.executor));

    info!(%address, "CronFerry API listening");

    let signal_tx = shutdown_tx.clone();
    let draining_on_signal = draining.clone();
    let (drain_started_tx, drain_started_rx) = tokio::sync::oneshot::channel();

    let mut server_task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown_signal().await;
                draining_on_signal.store(true, Ordering::Release);
                let _ = signal_tx.send(true);
                let _ = drain_started_tx.send(());
            })
            .await
    });

    let drain_deadline = async move {
        let _ = drain_started_rx.await;
        tokio::time::sleep(Duration::from_secs(http_drain_timeout)).await;
    };

    let result = tokio::select! {
        result = &mut server_task => Some(result),
        _ = drain_deadline => {
            server_task.abort();
            let _ = server_task.await;
            None
        }
    };

    if result.is_none() {
        tracing::warn!("HTTP request drain deadline elapsed; stopping remaining connections");
    }
    info!("CronFerry API stopped");

    let _ = shutdown_tx.send(true);

    match tokio::time::timeout(Duration::from_secs(5), &mut scheduler_task).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::error!(%error, "Scheduler task failed"),
        Err(_) => {
            tracing::warn!("Scheduler did not stop within shutdown bound");
            scheduler_task.abort();
            let _ = scheduler_task.await;
        }
    }

    if let Err(error) = executor_task.await {
        tracing::error!(%error, "Executor task failed");
    }

    // A cancelled request can leave SQLx waiting for a blocked query before rollback.
    if tokio::time::timeout(Duration::from_secs(2), pool.close())
        .await
        .is_err()
    {
        tracing::warn!("Database pool did not close within two seconds of shutdown");
    }
    telemetry.shutdown();

    if let Some(result) = result {
        result??;
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C signal handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM signal handler")
            .recv()
            .await;
    };

    #[cfg(unix)]
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    #[cfg(not(unix))]
    ctrl_c.await;

    info!("Shutdown signal received; draining active requests");
}
