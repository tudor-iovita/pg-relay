use std::net::SocketAddr;
use anyhow::{Context, Result};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info, warn};
use crate::state::SharedClusterState;

#[derive(Debug, Clone, Copy)]
pub enum RouteRole {
    Write,
    Read,
}

pub async fn run_listener(
    listen_addr: String,
    role: RouteRole,
    state: SharedClusterState,
) -> Result<()> {
    let listener = TcpListener::bind(&listen_addr)
        .await
        .with_context(|| format!("failed to bind {:?} listener on {}", role, listen_addr))?;

    info!(addr = %listen_addr, ?role, "listening for postgres connections");

    loop {
        let (client, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                error!(?err, ?role, "accept failed");
                continue;
            }
        };

        let st = state.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_client(client, peer, role, st).await {
                debug!(?peer, ?role, ?err, "connection closed with error");
            }
        });
    }
}

async fn handle_client(
    mut client: TcpStream,
    peer: SocketAddr,
    role: RouteRole,
    state: SharedClusterState,
) -> Result<()> {
    let _ = client.set_nodelay(true);

    let target = {
        let guard = state.read().await;
        match role {
            RouteRole::Write => guard.active_primary().cloned(),
            RouteRole::Read => guard.next_read_target().cloned(),
        }
    };

    let target = match target {
        Some(node) => node,
        None => {
            warn!(?peer, ?role, "no healthy backend node available");
            return Ok(());
        }
    };

    let mut upstream = TcpStream::connect(&target.addr)
        .await
        .with_context(|| format!("failed to connect to {} ({})", target.name, target.addr))?;
    let _ = upstream.set_nodelay(true);

    debug!(?peer, ?role, backend = %target.name, "proxying session");
    let (up, down) = copy_bidirectional(&mut client, &mut upstream).await?;
    debug!(?peer, backend = %target.name, up, down, "session finished");
    Ok(())
}
