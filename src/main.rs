mod config;

use std::env;
use anyhow::Result;
use tracing::info;
use crate::config::Config;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg_path = env::args().nth(1).unwrap_or_else(|| "config.toml".to_string());
    let cfg = Config::from_file(&cfg_path)?;
    cfg.validate()?;

    info!(
        write = %cfg.write_listen,
        read = %cfg.read_listen,
        primary = %cfg.primary.addr,
        replicas = cfg.replicas.len(),
        "loaded config"
    );
    Ok(())
}
