mod config;
mod proxy;
mod state;

use std::env;
use anyhow::Result;
use tracing::info;
use crate::config::Config;
use crate::proxy::{run_listener, RouteRole};
use crate::state::ClusterState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg_path = env::args().nth(1).unwrap_or_else(|| "config.toml".to_string());
    let cfg = Config::from_file(&cfg_path)?;
    cfg.validate()?;

    let state = ClusterState::from_config(&cfg).into_shared();
    info!(primary = %cfg.primary.addr, replicas = cfg.replicas.len(), "starting pg-relay");

    let write_task = run_listener(cfg.write_listen.clone(), RouteRole::Write, state.clone());
    let read_task = run_listener(cfg.read_listen.clone(), RouteRole::Read, state);

    tokio::try_join!(write_task, read_task)?;
    Ok(())
}
