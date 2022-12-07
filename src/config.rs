use std::fs;
use std::path::Path;
use anyhow::{bail, Context, Result};
use serde::Deserialize;
use crate::balancer::BalanceStrategy;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_write_listen")]
    pub write_listen: String,
    #[serde(default = "default_read_listen")]
    pub read_listen: String,
    #[serde(default)]
    pub read_strategy: BalanceStrategy,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    pub primary: NodeConfig,
    #[serde(default)]
    pub replicas: Vec<NodeConfig>,
    #[serde(default = "default_max_lag_ms")]
    pub max_lag_ms: u64,
    #[serde(default = "default_health_interval_ms")]
    pub health_check_interval_ms: u64,
    pub health_check_dsn: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct NodeConfig {
    pub name: String,
    pub addr: String,
}

fn default_write_listen() -> String { "0.0.0.0:5432".to_string() }
fn default_read_listen() -> String { "0.0.0.0:5433".to_string() }
fn default_max_connections() -> usize { 1024 }
fn default_max_lag_ms() -> u64 { 500 }
fn default_health_interval_ms() -> u64 { 1000 }

impl Config {
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = fs::read_to_string(path.as_ref())
            .with_context(|| format!("failed to read config file {:?}", path.as_ref()))?;
        Ok(toml::from_str(&content).context("failed to parse config.toml")?)
    }

    pub fn validate(&self) -> Result<()> {
        if self.primary.addr.trim().is_empty() { bail!("primary address cannot be empty"); }
        if self.max_connections == 0 { bail!("max_connections must be > 0"); }
        if self.health_check_interval_ms == 0 { bail!("health_check_interval_ms must be > 0"); }
        Ok(())
    }
}
