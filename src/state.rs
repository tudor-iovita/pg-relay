use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use crate::config::{Config, NodeConfig};

pub type SharedClusterState = Arc<RwLock<ClusterState>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeStatus {
    Healthy,
    Lagging,
    Down,
}

#[derive(Debug, Clone)]
pub struct NodeState {
    pub name: String,
    pub addr: String,
    pub status: NodeStatus,
    pub lag_ms: Option<u64>,
    pub lag_bytes: Option<i64>,
    pub replay_lsn: Option<u64>,
    pub consecutive_failures: u32,
}

impl From<&NodeConfig> for NodeState {
    fn from(cfg: &NodeConfig) -> Self {
        Self {
            name: cfg.name.clone(),
            addr: cfg.addr.clone(),
            status: NodeStatus::Healthy,
            lag_ms: Some(0),
            lag_bytes: Some(0),
            replay_lsn: None,
            consecutive_failures: 0,
        }
    }
}

#[derive(Debug)]
pub struct ClusterState {
    pub primary: NodeState,
    pub replicas: Vec<NodeState>,
    rr_cursor: AtomicUsize,
}

impl ClusterState {
    pub fn from_config(cfg: &Config) -> Self {
        Self {
            primary: NodeState::from(&cfg.primary),
            replicas: cfg.replicas.iter().map(NodeState::from).collect(),
            rr_cursor: AtomicUsize::new(0),
        }
    }

    pub fn into_shared(self) -> SharedClusterState {
        Arc::new(RwLock::new(self))
    }

    pub fn active_primary(&self) -> Option<&NodeState> {
        if self.primary.status == NodeStatus::Healthy { Some(&self.primary) } else { None }
    }

    pub fn next_read_target(&self) -> Option<&NodeState> {
        let healthy: Vec<&NodeState> = self.replicas.iter().filter(|r| r.status == NodeStatus::Healthy).collect();
        if healthy.is_empty() { return self.active_primary(); }
        let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
        Some(healthy[idx])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::balancer::BalanceStrategy;

    fn test_config() -> Config {
        Config {
            write_listen: "127.0.0.1:5432".to_string(),
            read_listen: "127.0.0.1:5433".to_string(),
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
        }
    }

    #[test]
    fn round_robin_skips_lagging_and_down_replicas() {
        let mut state = ClusterState::from_config(&test_config());
        state.replicas[0].status = NodeStatus::Lagging;
        assert_eq!(state.next_read_target().unwrap().name, "rep-2");
    }

    #[test]
    fn falls_back_to_primary_when_all_replicas_unhealthy() {
        let mut state = ClusterState::from_config(&test_config());
        state.replicas[0].status = NodeStatus::Down;
        state.replicas[1].status = NodeStatus::Lagging;
        assert_eq!(state.next_read_target().unwrap().name, "primary");
    }
}
