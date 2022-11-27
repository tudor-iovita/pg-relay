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
    pub replay_lsn: Option<u64>,
}

impl From<&NodeConfig> for NodeState {
    fn from(cfg: &NodeConfig) -> Self {
        Self {
            name: cfg.name.clone(),
            addr: cfg.addr.clone(),
            status: NodeStatus::Healthy,
            lag_ms: Some(0),
            replay_lsn: None,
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
        if self.primary.status == NodeStatus::Healthy {
            Some(&self.primary)
        } else {
            None
        }
    }

    pub fn next_read_target(&self) -> Option<&NodeState> {
        let healthy: Vec<&NodeState> = self
            .replicas
            .iter()
            .filter(|r| r.status == NodeStatus::Healthy)
            .collect();

        if healthy.is_empty() {
            return self.active_primary();
        }

        let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
        Some(healthy[idx])
    }
}
