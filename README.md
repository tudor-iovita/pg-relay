# pg-relay

Lightweight Postgres read/write router and automatic failover proxy written in Rust.

## Local test cluster

Spin up 1 primary (`localhost:15432`) and 2 streaming replicas (`localhost:15433`, `localhost:15434`):

    docker-compose up -d

Work in progress.
