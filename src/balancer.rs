use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use serde::Deserialize;
use crate::state::{ClusterState, NodeState, NodeStatus};

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BalanceStrategy {
    RoundRobin,
    LeastConnections,
}

impl Default for BalanceStrategy {
    fn default() -> Self { Self::RoundRobin }
}

#[derive(Debug)]
pub struct ReadBalancer {
    strategy: BalanceStrategy,
    rr_cursor: AtomicUsize,
    active_conns: Arc<Mutex<HashMap<String, usize>>>,
}

pub struct ConnGuard {
    node_name: String,
    active_conns: Arc<Mutex<HashMap<String, usize>>>,
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        let mut counts = self.active_conns.lock().unwrap();
        if let Some(c) = counts.get_mut(&self.node_name) {
            *c = c.saturating_sub(1);
        }
    }
}

impl ReadBalancer {
    pub fn new(strategy: BalanceStrategy) -> Self {
        Self { strategy, rr_cursor: AtomicUsize::new(0), active_conns: Arc::new(Mutex::new(HashMap::new())) }
    }

    pub fn acquire(&self, state: &ClusterState) -> Option<(NodeState, ConnGuard)> {
        let healthy: Vec<&NodeState> = state.replicas.iter().filter(|r| r.status == NodeStatus::Healthy).collect();
        let chosen = if healthy.is_empty() {
            state.active_primary()?
        } else {
            match self.strategy {
                BalanceStrategy::RoundRobin => {
                    let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
                    healthy[idx]
                }
                BalanceStrategy::LeastConnections => {
                    let counts = self.active_conns.lock().unwrap();
                    *healthy.iter().min_by_key(|n| counts.get(&n.name).copied().unwrap_or(0)).unwrap()
                }
            }
        };
        let mut counts = self.active_conns.lock().unwrap();
        *counts.entry(chosen.name.clone()).or_insert(0) += 1;
        let guard = ConnGuard { node_name: chosen.name.clone(), active_conns: self.active_conns.clone() };
        Some((chosen.clone(), guard))
    }
}
