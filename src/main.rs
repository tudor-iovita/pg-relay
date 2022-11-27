mod config;
mod state;

use std::env;
use anyhow::Result;
use tracing::info;
use crate::config::Config;
use crate::state::ClusterState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg_path = env::args().nth(1).unwrap_or_else(|| "config.toml".to_string());
    let cfg = Config::from_file(&cfg_path)?;
    cfg.validate()?;
    let _state = ClusterState::from_config(&cfg).into_shared();

    info!(
        write = %cfg.write_listen,
        read = %cfg.read_listen,
        primary = %cfg.primary.addr,
        replicas = cfg.replicas.len(),
        "initialized cluster state"
    );
    Ok(())
}
