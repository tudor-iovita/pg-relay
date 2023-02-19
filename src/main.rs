mod balancer;
mod config;
mod error;
mod failover;
mod health;
mod pg;
mod proxy;
mod state;

use std::env;
use std::sync::Arc;
use anyhow::Result;
use tokio::signal;
use tokio::sync::{watch, Semaphore};
use tracing::info;
use crate::balancer::ReadBalancer;
use crate::config::Config;
use crate::health::run_health_checker;
use crate::proxy::{run_listener, RouteRole};
use crate::state::ClusterState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg_path = env::args().nth(1).unwrap_or_else(|| "config.toml".to_string());
    let cfg = Config::from_file(&cfg_path)?;
    cfg.validate()?;

    let state = ClusterState::from_config(&cfg).into_shared();
    let balancer = Arc::new(ReadBalancer::new(cfg.read_strategy));
    let conn_limit = Arc::new(Semaphore::new(cfg.max_connections));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    info!(
        primary = %cfg.primary.addr,
        replicas = cfg.replicas.len(),
        max_connections = cfg.max_connections,
        "starting pg-relay"
    );

    let health_handle = tokio::spawn(run_health_checker(cfg.clone(), state.clone()));

    let mut write_handle = tokio::spawn(run_listener(
        cfg.write_listen.clone(),
        RouteRole::Write,
        state.clone(),
        balancer.clone(),
        conn_limit.clone(),
        shutdown_rx.clone(),
    ));
    let mut read_handle = tokio::spawn(run_listener(
        cfg.read_listen.clone(),
        RouteRole::Read,
        state,
        balancer,
        conn_limit,
        shutdown_rx,
    ));

    tokio::select! {
        _ = signal::ctrl_c() => {
            info!("received ctrl-c, shutting down listeners");
            let _ = shutdown_tx.send(true);
        }
        res = &mut write_handle => { res??; }
        res = &mut read_handle => { res??; }
    }

    health_handle.abort();
    let _ = tokio::join!(write_handle, read_handle);
    info!("pg-relay shutdown complete");
    Ok(())
}
