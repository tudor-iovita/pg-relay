use std::time::Duration;
use anyhow::{Context, Result};
use tokio::time::{interval, timeout};
use tokio_postgres::NoTls;
use tracing::{debug, info, warn};
use crate::config::Config;
use crate::state::{NodeState, NodeStatus, SharedClusterState};

const MAX_FAILURES: u32 = 3;
const PROBE_TIMEOUT: Duration = Duration::from_millis(800);

#[derive(Debug, Clone)]
pub struct ProbeOutcome {
    pub in_recovery: bool,
    pub lag_ms: u64,
    pub lag_bytes: i64,
}

pub fn apply_probe_result(node: &mut NodeState, res: Result<ProbeOutcome>, max_lag_ms: u64) {
    match res {
        Ok(out) => {
            node.consecutive_failures = 0;
            node.lag_ms = Some(out.lag_ms);
            node.lag_bytes = Some(out.lag_bytes);
            if out.in_recovery && out.lag_ms > max_lag_ms {
                if node.status != NodeStatus::Lagging {
                    warn!(node = %node.name, lag_ms = out.lag_ms, max_lag_ms, "replica lagging");
                }
                node.status = NodeStatus::Lagging;
            } else {
                if node.status != NodeStatus::Healthy {
                    info!(node = %node.name, "node recovered to healthy");
                }
                node.status = NodeStatus::Healthy;
            }
        }
        Err(err) => {
            node.consecutive_failures += 1;
            warn!(node = %node.name, failures = node.consecutive_failures, ?err, "health check failed");
            if node.consecutive_failures > MAX_FAILURES {
                node.status = NodeStatus::Down;
            }
        }
    }
}

pub async fn probe_node(addr: &str, base_dsn: &str) -> Result<ProbeOutcome> {
    let mut pg_cfg: tokio_postgres::Config = base_dsn
        .parse()
        .context("invalid health_check_dsn")?;

    let (host, port) = addr
        .rsplit_once(':')
        .with_context(|| format!("invalid node addr {}", addr))?;
    let port: u16 = port.parse().context("invalid node port")?;
    pg_cfg.host(host).port(port);

    let (client, connection) = timeout(PROBE_TIMEOUT, pg_cfg.connect(NoTls))
        .await
        .context("health check connect timed out")?
        .context("health check connect failed")?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            debug!(?e, "health check connection closed");
        }
    });

    let row = timeout(
        PROBE_TIMEOUT,
        client.query_one(
            "SELECT pg_is_in_recovery(), \
             COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::bigint * 1000, 0), \
             COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())::bigint, 0)",
            &[],
        ),
    )
    .await
    .context("health query timed out")?
    .context("health query failed")?;

    let in_recovery: bool = row.get(0);
    let lag_ms_raw: i64 = row.get(1);
    let lag_bytes: i64 = row.get(2);

    Ok(ProbeOutcome {
        in_recovery,
        lag_ms: lag_ms_raw.max(0) as u64,
        lag_bytes,
    })
}

pub async fn run_health_checker(cfg: Config, state: SharedClusterState) {
    let mut ticker = interval(Duration::from_millis(cfg.health_check_interval_ms));
    loop {
        ticker.tick().await;

        let (primary_addr, replica_addrs) = {
            let guard = state.read().await;
            let reps: Vec<String> = guard.replicas.iter().map(|r| r.addr.clone()).collect();
            (guard.primary.addr.clone(), reps)
        };

        let primary_res = probe_node(&primary_addr, &cfg.health_check_dsn).await;
        let mut replica_results = Vec::with_capacity(replica_addrs.len());
        for addr in &replica_addrs {
            replica_results.push(probe_node(addr, &cfg.health_check_dsn).await);
        }

        let mut guard = state.write().await;
        apply_probe_result(&mut guard.primary, primary_res, cfg.max_lag_ms);
        for (rep, res) in guard.replicas.iter_mut().zip(replica_results.into_iter()) {
            apply_probe_result(rep, res, cfg.max_lag_ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    fn sample_node() -> NodeState {
        NodeState {
            name: "rep-1".into(),
            addr: "127.0.0.1:15433".into(),
            status: NodeStatus::Healthy,
            lag_ms: Some(0),
            lag_bytes: Some(0),
            replay_lsn: None,
            consecutive_failures: 0,
        }
    }

    #[test]
    fn marks_replica_lagging_and_recovers() {
        let mut node = sample_node();
        apply_probe_result(&mut node, Ok(ProbeOutcome { in_recovery: true, lag_ms: 850, lag_bytes: 4096 }), 500);
        assert_eq!(node.status, NodeStatus::Lagging);

        apply_probe_result(&mut node, Ok(ProbeOutcome { in_recovery: true, lag_ms: 120, lag_bytes: 0 }), 500);
        assert_eq!(node.status, NodeStatus::Healthy);
    }

    #[test]
    fn marks_node_down_after_three_failures() {
        let mut node = sample_node();
        for _ in 0..2 {
            apply_probe_result(&mut node, Err(anyhow!("timeout")), 500);
            assert_eq!(node.status, NodeStatus::Healthy);
        }
        apply_probe_result(&mut node, Err(anyhow!("timeout")), 500);
        assert_eq!(node.status, NodeStatus::Down);
    }
}
