> **Warning:** This repository is archived and no longer maintained. It targets older Rust (1.65) and Tokio (1.21) versions and has known limitations—do not use it in production.

# pg-relay

Postgres read/write TCP proxy and automatic failover router written in Rust (1.65 / Tokio).

Made this to avoid setting up Patroni or pgpool when you just want basic read/write splitting and automatic standby promotion on a small primary + replica setup.

## How it works

- **Write endpoint (`:5432`)**: forwards TCP traffic straight to the active primary.
- **Read endpoint (`:5433`)**: balances incoming connections across healthy replicas (`round_robin` or `least_connections`). Falls back to primary if all replicas are lagging or down.
- **Health & lag checks**: polls every node on an interval (`pg_is_in_recovery()`, replay timestamp lag, and WAL LSN diff). Replicas behind `max_lag_ms` are marked `Lagging` and skipped for reads.
- **Auto failover**: if the primary fails 3 checks in a row, picks the healthy replica with the highest `pg_last_wal_replay_lsn()` and runs `SELECT pg_promote(wait => true)`.

## Quick start

1. Copy the example config and edit DSNs/ports if needed:

    cp config.example.toml config.toml

2. Start the local Postgres 15 test cluster (1 primary + 2 streaming replicas):

    docker-compose up -d

3. Run the proxy:

    cargo run -- config.toml

## Config options

- `write_listen` / `read_listen`: bind addresses for write and read ports
- `read_strategy`: `"round_robin"` (default) or `"least_connections"`
- `max_connections`: global concurrent connection cap (default `1024`)
- `max_lag_ms`: max allowed replication lag before a replica is quarantined
- `health_check_interval_ms`: how often nodes are polled
- `health_check_dsn`: Postgres connection string used by the health checker

## Testing failover locally

Connect `psql` through the write and read ports:

    psql postgres://postgres:postgres@127.0.0.1:5432/appdb
    psql postgres://postgres:postgres@127.0.0.1:5433/appdb

To simulate primary failure, stop the primary container and watch the logs promote the most up-to-date replica:

    docker stop pg-relay-primary

## Caveats / TODO

- Raw TCP proxy only (no query parsing or connection pooling yet)
- Old primary is not automatically re-attached as a replica after failover
- Need to add basic metrics / status endpoint
