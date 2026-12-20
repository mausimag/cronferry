use std::{sync::Arc, time::Duration};

use sqlx::PgPool;
use tokio::sync::{Notify, watch};
use tracing::{info, warn};
use uuid::Uuid;

use super::{Control, run_master};
use crate::db::membership::{self as db, Leadership};

pub const DEFAULT_COORDINATION_INTERVAL: Duration = Duration::from_secs(3);
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(10);
pub const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(1);
pub const EXPIRED_CLEANUP_LIMIT: i64 = 128;
const CLIENT_TIMEOUT_MARGIN: Duration = Duration::from_millis(250);
const MASTER_STOP_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MembershipTiming {
    pub coordination_interval: Duration,
    pub lease_duration: Duration,
    pub operation_timeout: Duration,
}

impl Default for MembershipTiming {
    fn default() -> Self {
        Self {
            coordination_interval: DEFAULT_COORDINATION_INTERVAL,
            lease_duration: DEFAULT_LEASE_DURATION,
            operation_timeout: DEFAULT_OPERATION_TIMEOUT,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Membership {
    node: db::NodeRegistration,
    timing: MembershipTiming,
}

static HOSTNAME: std::sync::LazyLock<Option<String>> = std::sync::LazyLock::new(|| {
    ["SCHEDULER_NODE_HOSTNAME", "HOSTNAME", "COMPUTERNAME"]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok())
        .chain(
            ["/proc/sys/kernel/hostname", "/etc/hostname"]
                .into_iter()
                .filter_map(|path| std::fs::read_to_string(path).ok()),
        )
        .map(|name| name.trim().to_owned())
        .find(|name| !name.is_empty() && !name.contains(char::is_control))
});

impl Membership {
    pub fn new(timing: MembershipTiming) -> Self {
        Self {
            node: db::NodeRegistration {
                id: Uuid::now_v7(),
                hostname: HOSTNAME.as_deref(),
                http_port: None,
                started_at: chrono::Utc::now(),
            },
            timing,
        }
    }

    pub fn with_http_port(mut self, port: u16) -> Self {
        self.node.http_port = Some(port);
        self
    }

    pub fn node_id(&self) -> Uuid {
        self.node.id
    }

    pub fn timing(&self) -> MembershipTiming {
        self.timing
    }

    fn lease_millis(&self) -> i64 {
        i64::try_from(self.timing.lease_duration.as_millis())
            .unwrap_or(i64::MAX)
            .max(1)
    }

    fn client_timeout(&self) -> Duration {
        self.timing.operation_timeout + CLIENT_TIMEOUT_MARGIN
    }

    async fn coordinate(
        &self,
        pool: &PgPool,
        known: Option<Leadership>,
    ) -> Result<Option<Leadership>, sqlx::Error> {
        db::coordinate(
            pool,
            self.node,
            known,
            self.lease_millis(),
            self.timing.operation_timeout,
        )
        .await
    }

    async fn cleanup_expired(&self, pool: &PgPool) -> Result<u64, sqlx::Error> {
        db::cleanup_expired_scheduler_nodes(
            pool,
            EXPIRED_CLEANUP_LIMIT,
            self.timing.operation_timeout,
        )
        .await
    }

    async fn withdraw(&self, pool: &PgPool, grant: Option<Leadership>) {
        let timeout = self.client_timeout();
        match tokio::time::timeout(
            timeout,
            db::release_and_remove_node(pool, self.node.id, grant, self.timing.operation_timeout),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(
                node_id = %self.node.id,
                %error,
                "Scheduler node withdrawal failed"
            ),
            Err(_) => warn!(
                node_id = %self.node.id,
                timeout_ms = timeout.as_millis(),
                "Scheduler node withdrawal timed out"
            ),
        }
    }
}

struct MasterState {
    grant: Leadership,
    control: watch::Sender<Control>,
    task: tokio::task::JoinHandle<()>,
    active: bool,
}

impl MasterState {
    fn spawn(pool: &PgPool, grant: Leadership, reconcile: Arc<Notify>) -> Self {
        let (control, control_rx) = watch::channel(Control::Active);
        let task = tokio::spawn(run_master(pool.clone(), grant, control_rx, reconcile));

        Self {
            grant,
            control,
            task,
            active: true,
        }
    }

    fn pause(&mut self) {
        if self.active {
            let _ = self.control.send(Control::Paused);
            self.active = false;
        }
    }

    fn resume(&mut self) {
        if !self.active {
            let _ = self.control.send(Control::Active);
            self.active = true;
        }
    }

    async fn stop(mut self) {
        let _ = self.control.send(Control::Stop);

        match tokio::time::timeout(MASTER_STOP_TIMEOUT, &mut self.task).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(%error, "Scheduler task failed while stopping"),
            Err(_) => {
                self.task.abort();
                let _ = self.task.await;
                warn!("Scheduler task did not stop within the shutdown bound");
            }
        }
    }
}

pub async fn run(pool: PgPool, mut shutdown: watch::Receiver<bool>, membership: Membership) {
    let node_id = membership.node_id();
    let reconcile = Arc::new(Notify::new());
    let mut master: Option<MasterState> = None;
    let mut known_leadership: Option<Leadership> = None;
    let mut registered = false;
    let mut tick = tokio::time::interval(membership.timing.coordination_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = tick.tick() => {}
            _ = reconcile.notified() => {
                if let Some(state) = master.as_mut() {
                    state.pause();
                }
            }
            joined = async {
                match master.as_mut() {
                    Some(state) => (&mut state.task).await,
                    None => std::future::pending().await,
                }
            } => {
                master = None;
                known_leadership = None;
                match joined {
                    Ok(()) => warn!(node_id = %node_id, "Scheduler task stopped unexpectedly"),
                    Err(error) => warn!(node_id = %node_id, %error, "Scheduler task failed"),
                }
                continue;
            }
        }

        let coordinated = tokio::time::timeout(
            membership.client_timeout(),
            membership.coordinate(&pool, known_leadership),
        )
        .await;

        match coordinated {
            Ok(Ok(Some(grant))) => {
                if !registered {
                    registered = true;
                    info!(node_id = %node_id, "Scheduler node registered");
                }

                match master.as_mut() {
                    Some(state) if state.grant.same_grant(&grant) => {
                        let promoted_at = grant.promoted_at;
                        state.grant = grant;
                        if !state.active {
                            info!(
                                node_id = %node_id,
                                epoch = grant.epoch,
                                promoted_at = %promoted_at,
                                "Scheduler leadership confirmed; resuming"
                            );
                            state.resume();
                        }
                    }
                    Some(_) => {
                        let previous = master.take().expect("master exists");
                        let previous_epoch = previous.grant.epoch;
                        previous.stop().await;
                        info!(
                            node_id = %node_id,
                            previous_epoch,
                            epoch = grant.epoch,
                            promoted_at = %grant.promoted_at,
                            "Scheduler leadership changed; rebuilding"
                        );
                        let state = MasterState::spawn(&pool, grant, reconcile.clone());
                        info!(
                            node_id = %node_id,
                            epoch = grant.epoch,
                            promoted_at = %grant.promoted_at,
                            "Scheduler leadership acquired"
                        );
                        master = Some(state);
                    }
                    None => {
                        let state = MasterState::spawn(&pool, grant, reconcile.clone());
                        info!(
                            node_id = %node_id,
                            epoch = grant.epoch,
                            promoted_at = %grant.promoted_at,
                            "Scheduler leadership acquired"
                        );
                        master = Some(state);
                    }
                }

                known_leadership = Some(grant);
            }
            Ok(Ok(None)) => {
                if !registered {
                    registered = true;
                    info!(node_id = %node_id, "Scheduler node registered");
                }

                if known_leadership.take().is_some() {
                    warn!(node_id = %node_id, "Scheduler leadership lost");
                }

                if let Some(state) = master.take() {
                    state.stop().await;
                }
            }
            Ok(Err(error)) => {
                warn!(node_id = %node_id, %error, "Scheduler coordination failed");
                if let Some(state) = master.as_mut() {
                    if state.active {
                        warn!(
                            node_id = %node_id,
                            epoch = state.grant.epoch,
                            "Scheduler leadership uncertain; pausing local scheduling"
                        );
                    }
                    state.pause();
                }
            }
            Err(_) => {
                warn!(
                    node_id = %node_id,
                    timeout_ms = membership.client_timeout().as_millis(),
                    "Scheduler coordination timed out"
                );
                if let Some(state) = master.as_mut() {
                    if state.active {
                        warn!(
                            node_id = %node_id,
                            epoch = state.grant.epoch,
                            "Scheduler leadership uncertain; pausing local scheduling"
                        );
                    }
                    state.pause();
                }
            }
        }

        if let Ok(Ok(deleted)) = tokio::time::timeout(
            membership.client_timeout(),
            membership.cleanup_expired(&pool),
        )
        .await
            && deleted > 0
        {
            tracing::debug!(node_id = %node_id, deleted, "Expired scheduler nodes cleaned");
        }
    }

    if let Some(state) = master.take() {
        state.stop().await;
    }

    membership.withdraw(&pool, known_leadership).await;
}
