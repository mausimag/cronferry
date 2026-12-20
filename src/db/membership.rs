use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row, postgres::PgRow, types::Uuid};

use super::begin_bounded;

#[derive(Clone, Copy, Debug)]
pub struct NodeRegistration {
    pub id: Uuid,
    pub hostname: Option<&'static str>,
    pub http_port: Option<u16>,
    pub started_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Leadership {
    pub node_id: Uuid,
    pub epoch: i64,
    pub promoted_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
}

impl Leadership {
    pub fn same_grant(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.epoch == other.epoch
            && self.promoted_at == other.promoted_at
    }
}

fn leadership_from_row(row: &PgRow) -> Result<Leadership, sqlx::Error> {
    let node_id = row
        .try_get::<Option<Uuid>, _>("node_id")?
        .ok_or_else(|| sqlx::Error::Protocol("leader node_id is missing".into()))?;

    Ok(Leadership {
        node_id,
        epoch: row.try_get("epoch")?,
        promoted_at: row.try_get("promoted_at")?,
        lease_until: row.try_get("lease_until")?,
    })
}

type LeaderRow = (Option<Uuid>, i64, DateTime<Utc>, DateTime<Utc>, bool);

async fn read_leader_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<LeaderRow, sqlx::Error> {
    let row = sqlx::query(
        "SELECT node_id, epoch, promoted_at, lease_until,
                lease_until > clock_timestamp() AS valid
         FROM scheduler_leader
         WHERE id = 1",
    )
    .fetch_one(&mut **tx)
    .await?;

    Ok((
        row.try_get("node_id")?,
        row.try_get("epoch")?,
        row.try_get("promoted_at")?,
        row.try_get("lease_until")?,
        row.try_get("valid")?,
    ))
}

pub async fn coordinate(
    pool: &PgPool,
    node: NodeRegistration,
    known: Option<Leadership>,
    lease_millis: i64,
    timeout: Duration,
) -> Result<Option<Leadership>, sqlx::Error> {
    let mut tx = begin_bounded(pool, timeout, timeout).await?;

    sqlx::query(
        "INSERT INTO scheduler_nodes (id, lease_until, hostname, ip_address, http_port, started_at)
         VALUES ($1, clock_timestamp() + ($2 * interval '1 millisecond'), $3, inet_client_addr(), $4, $5)
         ON CONFLICT (id) DO UPDATE
         SET lease_until = GREATEST(scheduler_nodes.lease_until, EXCLUDED.lease_until)",
    )
    .bind(node.id)
    .bind(lease_millis)
    .bind(node.hostname)
    .bind(node.http_port.map(i32::from))
    .bind(node.started_at)
    .execute(&mut *tx)
    .await?;

    let (owner, _, _, _, valid) = read_leader_row(&mut tx).await?;

    if valid && owner != Some(node.id) {
        tx.commit().await?;
        return Ok(None);
    }

    // Serialize owner decisions and renewal behind a conflicting row lock before
    // reading fresh database time. Healthy followers returned above stay read-only.
    sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR UPDATE")
        .execute(&mut *tx)
        .await?;
    let (owner, epoch, promoted_at, lease_until, valid) = read_leader_row(&mut tx).await?;

    if valid && owner == Some(node.id) {
        let renew_matching_epoch = match known {
            Some(grant) if grant.node_id == node.id && grant.epoch == epoch => Some(epoch),
            Some(_) => None,
            None => Some(epoch),
        };

        if let Some(epoch) = renew_matching_epoch {
            let renewed = sqlx::query(
                "UPDATE scheduler_leader
                 SET lease_until = clock_timestamp() + ($1 * interval '1 millisecond')
                 WHERE id = 1
                   AND node_id = $2
                   AND epoch = $3
                   AND lease_until > clock_timestamp()
                 RETURNING node_id, epoch, promoted_at, lease_until",
            )
            .bind(lease_millis)
            .bind(node.id)
            .bind(epoch)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some(row) = renewed {
                let leadership = leadership_from_row(&row)?;
                tx.commit().await?;
                return Ok(Some(leadership));
            }
        } else {
            tx.commit().await?;
            return Ok(Some(Leadership {
                node_id: node.id,
                epoch,
                promoted_at,
                lease_until,
            }));
        }
    }

    if valid && owner != Some(node.id) {
        tx.commit().await?;
        return Ok(None);
    }

    let promoted = sqlx::query(
        "WITH decision AS (SELECT clock_timestamp() AS at)
         UPDATE scheduler_leader
         SET node_id = $1,
             epoch = epoch + 1,
             promoted_at = decision.at,
             lease_until = decision.at + ($2 * interval '1 millisecond')
         FROM decision
         WHERE id = 1
           AND (node_id IS NULL OR lease_until <= decision.at)
         RETURNING node_id, epoch, promoted_at, lease_until",
    )
    .bind(node.id)
    .bind(lease_millis)
    .fetch_optional(&mut *tx)
    .await?;

    let leadership = promoted.as_ref().map(leadership_from_row).transpose()?;
    tx.commit().await?;
    Ok(leadership)
}

pub async fn release_and_remove_node(
    pool: &PgPool,
    node_id: Uuid,
    grant: Option<Leadership>,
    timeout: Duration,
) -> Result<(), sqlx::Error> {
    let mut tx = begin_bounded(pool, timeout, timeout).await?;

    if let Some(grant) = grant {
        sqlx::query(
            "UPDATE scheduler_leader
             SET node_id = NULL, lease_until = clock_timestamp()
             WHERE id = 1 AND node_id = $1 AND epoch = $2",
        )
        .bind(node_id)
        .bind(grant.epoch)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        "DELETE FROM scheduler_nodes AS node
         WHERE node.id = $1
           AND NOT EXISTS (
               SELECT 1
               FROM scheduler_leader
               WHERE id = 1
                 AND node_id = $1
                 AND lease_until > clock_timestamp()
           )",
    )
    .bind(node_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub struct SchedulerNode {
    pub id: Uuid,
    pub hostname: Option<String>,
    pub ip_address: Option<String>,
    pub http_port: Option<i32>,
    pub started_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
    pub role: String,
}

pub async fn live_scheduler_nodes(
    pool: &PgPool,
    timeout: Duration,
) -> Result<Vec<SchedulerNode>, sqlx::Error> {
    let mut tx = begin_bounded(pool, timeout, timeout).await?;
    let result = sqlx::query_as(
        "SELECT node.id,
                node.hostname,
                host(node.ip_address) AS ip_address,
                node.http_port,
                node.started_at,
                node.lease_until,
                CASE
                    WHEN leader.node_id = node.id AND leader.lease_until > now() THEN 'master'
                    ELSE 'worker'
                END AS role
         FROM scheduler_nodes AS node
         LEFT JOIN scheduler_leader AS leader ON leader.id = 1
         WHERE node.lease_until > now()
         ORDER BY node.id",
    )
    .fetch_all(&mut *tx)
    .await;

    match result {
        Ok(nodes) => {
            tx.commit().await?;
            Ok(nodes)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

pub async fn cleanup_expired_scheduler_nodes(
    pool: &PgPool,
    limit: i64,
    timeout: Duration,
) -> Result<u64, sqlx::Error> {
    if limit <= 0 {
        return Ok(0);
    }

    let mut tx = begin_bounded(pool, timeout, timeout).await?;
    let result = sqlx::query(
        "DELETE FROM scheduler_nodes AS node
         WHERE node.lease_until <= now()
           AND NOT EXISTS (
               SELECT 1
               FROM scheduler_leader
               WHERE id = 1
                 AND node_id = node.id
                 AND lease_until > now()
           )
           AND node.id IN (
               SELECT expired.id
               FROM scheduler_nodes AS expired
               WHERE expired.lease_until <= now()
               ORDER BY expired.lease_until, expired.id
               LIMIT $1
           )",
    )
    .bind(limit)
    .execute(&mut *tx)
    .await;

    match result {
        Ok(result) => {
            let deleted = result.rows_affected();
            tx.commit().await?;
            Ok(deleted)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, postgres::PgPoolOptions, types::Uuid};

    use super::*;

    fn node() -> NodeRegistration {
        NodeRegistration {
            id: Uuid::now_v7(),
            hostname: Some("test-node"),
            http_port: Some(8080),
            started_at: Utc::now(),
        }
    }

    fn timeout() -> Duration {
        Duration::from_millis(500)
    }

    async fn current_leader(pool: &PgPool) -> (Option<Uuid>, i64, DateTime<Utc>, DateTime<Utc>) {
        let row = sqlx::query(
            "SELECT node_id, epoch, promoted_at, lease_until
             FROM scheduler_leader WHERE id = 1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        (
            row.get("node_id"),
            row.get("epoch"),
            row.get("promoted_at"),
            row.get("lease_until"),
        )
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn seeded_leader_is_unowned_and_expired(pool: PgPool) {
        let (node_id, epoch, promoted_at, lease_until) = current_leader(&pool).await;
        assert_eq!(node_id, None);
        assert_eq!(epoch, 0);
        assert!(lease_until <= Utc::now());
        assert!(promoted_at <= Utc::now());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn acquisition_registers_node_and_returns_exact_stored_timestamp(pool: PgPool) {
        let node = node();
        let leader = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .expect("empty leader should be acquired");
        assert_eq!(leader.node_id, node.id);
        assert_eq!(leader.epoch, 1);

        let (owner, epoch, promoted_at, lease_until) = current_leader(&pool).await;
        assert_eq!(owner, Some(node.id));
        assert_eq!(epoch, 1);
        assert_eq!(leader.promoted_at, promoted_at);
        assert_eq!(leader.lease_until, lease_until);
        assert!(lease_until > promoted_at);

        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].id, node.id);
        assert_eq!(live[0].role, "master");
        assert_eq!(live[0].http_port, Some(8080));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn follower_path_does_not_write_the_leader_row(pool: PgPool) {
        let leader_node = node();
        let leader = coordinate(&pool, leader_node, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        let before = current_leader(&pool).await;

        let follower = node();
        let result = coordinate(&pool, follower, None, 10_000, timeout())
            .await
            .unwrap();
        assert!(result.is_none());

        let after = current_leader(&pool).await;
        assert_eq!(before, after);
        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        assert_eq!(live.len(), 2);
        assert_eq!(
            live.iter()
                .filter(|node| node.role == "master")
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            vec![leader.node_id]
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn simultaneous_candidates_converge_on_one_epoch_increment(pool: PgPool) {
        let first = node();
        let second = node();
        let (a, b) = tokio::join!(
            coordinate(&pool, first, None, 10_000, timeout()),
            coordinate(&pool, second, None, 10_000, timeout())
        );
        let a = a.unwrap();
        let b = b.unwrap();
        assert_ne!(a.is_some(), b.is_some(), "exactly one candidate wins");
        let winner = a.or(b).unwrap();
        assert_eq!(winner.epoch, 1);

        let (owner, epoch, promoted_at, _) = current_leader(&pool).await;
        assert_eq!(owner, Some(winner.node_id));
        assert_eq!(epoch, 1);
        assert_eq!(promoted_at, winner.promoted_at);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn renewal_keeps_epoch_and_promotion_timestamp_for_valid_grant(pool: PgPool) {
        let node = node();
        let acquired = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let renewed = coordinate(&pool, node, Some(acquired), 10_000, timeout())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(renewed.epoch, acquired.epoch);
        assert_eq!(renewed.promoted_at, acquired.promoted_at);
        assert!(renewed.lease_until > acquired.lease_until);
        let (owner, epoch, promoted_at, _) = current_leader(&pool).await;
        assert_eq!(owner, Some(node.id));
        assert_eq!(epoch, acquired.epoch);
        assert_eq!(promoted_at, acquired.promoted_at);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn delayed_renewal_never_resurrects_an_expired_grant(pool: PgPool) {
        let node = node();
        let acquired = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        sqlx::query(
            "UPDATE scheduler_leader
             SET lease_until = clock_timestamp() - interval '1 second'
             WHERE id = 1",
        )
        .execute(&pool)
        .await
        .unwrap();

        let reacquired = coordinate(&pool, node, Some(acquired), 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reacquired.epoch, acquired.epoch + 1);
        assert!(reacquired.promoted_at > acquired.promoted_at);
        assert!(reacquired.lease_until > reacquired.promoted_at);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn same_node_new_epoch_is_recognized_without_reusing_old_epoch(pool: PgPool) {
        let node = node();
        let acquired = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        sqlx::query(
            "UPDATE scheduler_leader
             SET epoch = 7,
                 promoted_at = clock_timestamp(),
                 lease_until = clock_timestamp() + interval '10 seconds'
             WHERE id = 1",
        )
        .execute(&pool)
        .await
        .unwrap();
        let before = current_leader(&pool).await;

        let observed = coordinate(&pool, node, Some(acquired), 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.epoch, 7);
        assert_eq!(observed.promoted_at, before.2);
        assert_eq!(current_leader(&pool).await, before);

        let renewed = coordinate(&pool, node, Some(observed), 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(renewed.epoch, 7);
        assert_eq!(renewed.promoted_at, before.2);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn reconciliation_adopts_committed_grant_without_incrementing_epoch(pool: PgPool) {
        let node = node();
        let inserted = sqlx::query(
            "UPDATE scheduler_leader
             SET node_id = $1,
                 epoch = 5,
                 promoted_at = clock_timestamp(),
                 lease_until = clock_timestamp() + interval '5 seconds'
             WHERE id = 1
             RETURNING promoted_at, lease_until",
        )
        .bind(node.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let promoted_at: DateTime<Utc> = inserted.get("promoted_at");
        let old_lease: DateTime<Utc> = inserted.get("lease_until");

        tokio::time::sleep(Duration::from_millis(5)).await;
        let observed = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .expect("valid own grant is reconciled");
        assert_eq!(observed.epoch, 5);
        assert_eq!(observed.promoted_at, promoted_at);
        assert!(observed.lease_until > old_lease);
        let (_, epoch, stored_promoted_at, _) = current_leader(&pool).await;
        assert_eq!(epoch, 5);
        assert_eq!(stored_promoted_at, promoted_at);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn stale_withdrawal_cannot_clear_a_successor_or_remove_live_leader(pool: PgPool) {
        let old = node();
        let old_grant = coordinate(&pool, old, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        sqlx::query(
            "UPDATE scheduler_leader
             SET lease_until = clock_timestamp() - interval '1 second'
             WHERE id = 1",
        )
        .execute(&pool)
        .await
        .unwrap();

        let successor = node();
        let successor_grant = coordinate(&pool, successor, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(successor_grant.epoch, old_grant.epoch + 1);

        release_and_remove_node(&pool, old.id, Some(old_grant), timeout())
            .await
            .unwrap();
        let (owner, epoch, _, _) = current_leader(&pool).await;
        assert_eq!(owner, Some(successor.id));
        assert_eq!(epoch, successor_grant.epoch);

        release_and_remove_node(&pool, successor.id, Some(successor_grant), timeout())
            .await
            .unwrap();
        let (owner, epoch, _, lease_until) = current_leader(&pool).await;
        assert_eq!(owner, None);
        assert_eq!(epoch, successor_grant.epoch);
        assert!(lease_until <= Utc::now());
        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        assert!(live.is_empty());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn blocked_acquisition_times_out_then_reconciles(pool: PgPool) {
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR UPDATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let candidate = node();
        let error = coordinate(&pool, candidate, None, 10_000, Duration::from_millis(100))
            .await
            .expect_err("acquisition must be bounded by lock timeout");
        assert!(
            matches!(&error, sqlx::Error::Database(database)
                if database.code().is_some_and(|code| matches!(code.as_ref(), "55P03" | "57014"))),
            "{error}"
        );
        lock.rollback().await.unwrap();

        let acquired = coordinate(&pool, candidate, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(acquired.epoch, 1);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn shared_guard_blocks_promotion_and_promotion_fences_old_epoch(pool: PgPool) {
        let mut guard = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM scheduler_leader WHERE id = 1 FOR SHARE")
            .execute(&mut *guard)
            .await
            .unwrap();

        let contender = node();
        let mut promotion = tokio::spawn({
            let pool = pool.clone();
            async move { coordinate(&pool, contender, None, 10_000, timeout()).await }
        });
        let early = tokio::time::timeout(Duration::from_millis(150), &mut promotion).await;
        assert!(early.is_err(), "promotion must wait for the shared guard");
        guard.commit().await.unwrap();

        let acquired = tokio::time::timeout(timeout(), promotion)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(acquired.epoch, 1);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn live_node_roles_follow_only_a_valid_leader_grant(pool: PgPool) {
        let live_master = node();
        let live_worker = node();
        let expired_node = node();
        for &id in &[live_master.id, live_worker.id] {
            sqlx::query(
                "INSERT INTO scheduler_nodes (id, lease_until)
                 VALUES ($1, clock_timestamp() + interval '30 seconds')",
            )
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO scheduler_nodes (id, lease_until)
             VALUES ($1, clock_timestamp() - interval '1 second')",
        )
        .bind(expired_node.id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE scheduler_leader
             SET node_id = $1,
                 epoch = 3,
                 promoted_at = clock_timestamp(),
                 lease_until = clock_timestamp() + interval '10 seconds'
             WHERE id = 1",
        )
        .bind(live_master.id)
        .execute(&pool)
        .await
        .unwrap();

        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        let roles: Vec<(Uuid, String)> = live
            .iter()
            .map(|node| (node.id, node.role.clone()))
            .collect();
        assert_eq!(
            roles,
            vec![
                (live_master.id, "master".into()),
                (live_worker.id, "worker".into())
            ]
        );

        sqlx::query(
            "UPDATE scheduler_leader
             SET lease_until = clock_timestamp() - interval '1 second'
             WHERE id = 1",
        )
        .execute(&pool)
        .await
        .unwrap();
        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        assert_eq!(live.len(), 2);
        assert!(live.iter().all(|node| node.role == "worker"));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn cleanup_is_bounded_and_never_resets_epoch(pool: PgPool) {
        let expired: Vec<Uuid> = (1u128..=5).map(Uuid::from_u128).collect();
        for &id in &expired {
            sqlx::query(
                "INSERT INTO scheduler_nodes (id, lease_until)
                 VALUES ($1, clock_timestamp() - interval '1 second')",
            )
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query(
            "UPDATE scheduler_leader SET epoch = 9, node_id = NULL,
                    lease_until = clock_timestamp() - interval '1 second'
             WHERE id = 1",
        )
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(
            cleanup_expired_scheduler_nodes(&pool, 0, timeout())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            cleanup_expired_scheduler_nodes(&pool, 2, timeout())
                .await
                .unwrap(),
            2
        );
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_nodes")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(remaining, 3);
        let (owner, epoch, _, _) = current_leader(&pool).await;
        assert_eq!(owner, None);
        assert_eq!(epoch, 9);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn expired_node_cleanup_preserves_live_master(pool: PgPool) {
        let node = node();
        let grant = coordinate(&pool, node, None, 10_000, timeout())
            .await
            .unwrap()
            .unwrap();
        sqlx::query(
            "UPDATE scheduler_nodes
             SET lease_until = clock_timestamp() - interval '1 second'
             WHERE id = $1",
        )
        .bind(node.id)
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(
            cleanup_expired_scheduler_nodes(&pool, 128, timeout())
                .await
                .unwrap(),
            0
        );
        let live = live_scheduler_nodes(&pool, timeout()).await.unwrap();
        assert!(live.is_empty(), "expired node is hidden from live list");
        assert_eq!(current_leader(&pool).await.1, grant.epoch);
    }

    #[tokio::test]
    async fn closed_pool_errors_are_bounded() {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy("postgresql://cronferry:cronferry@127.0.0.1:1/cronferry")
            .unwrap();
        pool.close().await;
        assert!(
            live_scheduler_nodes(&pool, Duration::from_millis(50))
                .await
                .is_err()
        );
        assert!(
            coordinate(&pool, node(), None, 10_000, Duration::from_millis(50))
                .await
                .is_err()
        );
    }
}
