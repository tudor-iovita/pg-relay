use std::time::Duration;
use anyhow::{Context, Result};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};
use tracing::debug;

pub async fn connect_node(addr: &str, base_dsn: &str, op_timeout: Duration) -> Result<Client> {
    let mut pg_cfg: tokio_postgres::Config = base_dsn
        .parse()
        .context("invalid health_check_dsn")?;

    let (host, port) = addr
        .rsplit_once(':')
        .with_context(|| format!("invalid node addr {}", addr))?;
    let port: u16 = port.parse().context("invalid node port")?;
    pg_cfg.host(host).port(port);

    let (client, connection) = timeout(op_timeout, pg_cfg.connect(NoTls))
        .await
        .context("postgres connect timed out")?
        .context("postgres connect failed")?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            debug!(?e, "control postgres connection closed");
        }
    });

    Ok(client)
}
