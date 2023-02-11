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
