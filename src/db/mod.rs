pub mod membership;

use std::time::Duration;

use sqlx::{PgPool, Postgres, postgres::PgPoolOptions};

pub async fn connect(database_url: &str, max_connections: u32) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(database_url)
        .await
}

pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    sqlx::migrate!().run(pool).await
}

pub async fn scheduler_version(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar!("SELECT version FROM scheduler_state WHERE id = 1")
        .fetch_one(pool)
        .await
}

/// Transaction-local idle bound for transactions that coordinate or fence leadership.
/// Five seconds sits below the ten-second lease with ample normal round-trip margin.
pub(crate) const TRANSACTION_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn begin_bounded(
    pool: &PgPool,
    statement_timeout: Duration,
    lock_timeout: Duration,
) -> Result<sqlx::Transaction<'_, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "SELECT set_config('statement_timeout', $1, true),
                set_config('lock_timeout', $2, true),
                set_config('idle_in_transaction_session_timeout', $3, true)",
    )
    .bind(format!("{}ms", statement_timeout.as_millis().max(1)))
    .bind(format!("{}ms", lock_timeout.as_millis().max(1)))
    .bind(format!("{}ms", TRANSACTION_IDLE_TIMEOUT.as_millis().max(1)))
    .execute(&mut *tx)
    .await?;

    Ok(tx)
}
