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
}

impl ClusterState {
    pub fn from_config(cfg: &Config) -> Self {
        Self {
            primary: NodeState::from(&cfg.primary),
            replicas: cfg.replicas.iter().map(NodeState::from).collect(),
        }
    }

    pub fn into_shared(self) -> SharedClusterState {
        Arc::new(RwLock::new(self))
    }

    pub fn active_primary(&self) -> Option<&NodeState> {
        if self.primary.status == NodeStatus::Healthy { Some(&self.primary) } else { None }
    }

    pub fn summary(&self) -> String {
        let healthy_reps = self.replicas.iter().filter(|r| r.status == NodeStatus::Healthy).count();
        format!("primary={}({:?}) replicas={}/{}", self.primary.name, self.primary.status, healthy_reps)
    }
}
