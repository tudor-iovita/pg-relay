use std::time::Duration;
use anyhow::{bail, Context, Result};
use tokio::time::timeout;
use tokio_postgres::NoTls;
use tracing::{debug, error, info, warn};
use crate::state::{ClusterState, NodeState, NodeStatus, SharedClusterState};

const PROMOTE_TIMEOUT: Duration = Duration::from_secs(10);

pub fn select_promotion_candidate(state: &ClusterState) -> Option<NodeState> {
    state
        .replicas
        .iter()
        .filter(|r| r.status == NodeStatus::Healthy)
        .max_by_key(|r| r.replay_lsn.unwrap_or(0))
        .cloned()
}

pub async fn promote_standby(addr: &str, base_dsn: &str) -> Result<()> {
    let mut pg_cfg: tokio_postgres::Config = base_dsn
        .parse()
        .context("invalid health_check_dsn")?;

    let (host, port) = addr
        .rsplit_once(':')
        .with_context(|| format!("invalid node addr {}", addr))?;
    let port: u16 = port.parse().context("invalid node port")?;
    pg_cfg.host(host).port(port);

    let (client, connection) = timeout(PROMOTE_TIMEOUT, pg_cfg.connect(NoTls))
        .await
        .context("promote connect timed out")?
        .context("promote connect failed")?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            debug!(?e, "promote connection closed");
        }
    });

    let row = timeout(
        PROMOTE_TIMEOUT,
        client.query_one("SELECT pg_promote(wait => true)", &[]),
    )
    .await
    .context("pg_promote query timed out")?
    .context("pg_promote query failed")?;

    let promoted: bool = row.get(0);
    if !promoted {
        bail!("pg_promote returned false for {}", addr);
    }
    Ok(())
}

pub fn swap_promoted_primary(state: &mut ClusterState, candidate_name: &str) {
    if let Some(rep) = state.replicas.iter().find(|r| r.name == candidate_name).cloned() {
        let old_primary = state.primary.name.clone();
        state.primary = NodeState {
            status: NodeStatus::Healthy,
            lag_ms: Some(0),
            lag_bytes: Some(0),
            consecutive_failures: 0,
            ..rep
        };
        warn!(old_primary = %old_primary, new_primary = %state.primary.name, "failover: promoted standby to primary");
    }
}

pub async fn maybe_failover(base_dsn: &str, state: &SharedClusterState) {
    let candidate = {
        let guard = state.read().await;
        if guard.primary.status != NodeStatus::Down {
            return;
        }
        select_promotion_candidate(&guard)
    };

    let candidate = match candidate {
        Some(node) => node,
        None => {
            error!("primary is down but no healthy standby is available for promotion");
            return;
        }
    };

    info!(
        candidate = %candidate.name,
        addr = %candidate.addr,
        replay_lsn = ?candidate.replay_lsn,
        "initiating automatic failover"
    );

    if let Err(err) = promote_standby(&candidate.addr, base_dsn).await {
        error!(candidate = %candidate.name, ?err, "standby promotion failed");
        return;
    }

    let mut guard = state.write().await;
    if guard.primary.status == NodeStatus::Down {
        swap_promoted_primary(&mut guard, &candidate.name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::balancer::BalanceStrategy;
    use crate::config::{Config, NodeConfig};
    use crate::health::parse_lsn;

    fn test_state() -> ClusterState {
        let cfg = Config {
            write_listen: "127.0.0.1:5432".into(),
            read_listen: "127.0.0.1:5433".into(),
            read_strategy: BalanceStrategy::RoundRobin,
            max_connections: 100,
            primary: NodeConfig { name: "primary".into(), addr: "127.0.0.1:15432".into() },
            replicas: vec![
                NodeConfig { name: "rep-1".into(), addr: "127.0.0.1:15433".into() },
                NodeConfig { name: "rep-2".into(), addr: "127.0.0.1:15434".into() },
            ],
            max_lag_ms: 500,
            health_check_interval_ms: 1000,
            health_check_dsn: "postgres://postgres@localhost/postgres".into(),
        };
        ClusterState::from_config(&cfg)
    }

    #[test]
    fn picks_healthy_replica_with_highest_replay_lsn() {
        let mut state = test_state();
        state.replicas[0].replay_lsn = parse_lsn("0/3000100");
        state.replicas[1].replay_lsn = parse_lsn("0/3000580");

        let candidate = select_promotion_candidate(&state).unwrap();
        assert_eq!(candidate.name, "rep-2");
    }

    #[test]
    fn swaps_primary_and_removes_from_replicas() {
        let mut state = test_state();
        state.primary.status = NodeStatus::Down;
        swap_promoted_primary(&mut state, "rep-2");

        assert_eq!(state.primary.name, "rep-2");
        assert_eq!(state.primary.status, NodeStatus::Healthy);
        assert_eq!(state.replicas.len(), 1);
        assert_eq!(state.replicas[0].name, "rep-1");
    }
}
