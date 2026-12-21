# OmenDB

OmenDB is a single-node relational database written in Rust. The PostgreSQL
wire server and Rust API share a SQL engine and local storage.

**Development preview.** Use disposable data and trusted local clients.
SQL support is partial, the server does not terminate TLS, and storage
formats can change. See [compatibility and limits](docs/pgwire-compatibility.md).

The published `omendb` 0.0.37 packages are a different, embedded vector
database. Their APIs and data directories are not compatible with this
server. Keep existing data separate.

## Run the server

```sh
cargo run --features pgwire --bin omendbd -- \
  --path ./omendb-data --bind 127.0.0.1:5432
```

A new database allows loopback bootstrap until you provision the first
principal. Stop the server with Ctrl-C. See the [runbook](docs/runbook.md)
for authentication, upgrades, logical dumps and recovery.

## Use from Rust

Use this workspace or a Git dependency for the relational API. Start with
a fresh directory distinct from any running server:

```rust
use omendb::{RelationalBackendConfig, RelationalDatabase};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut database =
        RelationalDatabase::create(RelationalBackendConfig::new("./omendb-rust-demo"))?;
    database.execute_sql(
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, name TEXT NOT NULL)",
    )?;
    database.execute_sql("INSERT INTO accounts VALUES (1, 'Alice'), (2, 'Bob')")?;
    let result = database.execute_sql("SELECT id, name FROM accounts ORDER BY id")?;
    println!("{:?}", result.rows);
    database.close()?;
    Ok(())
}
```

Use a new directory. Each direct SQL write is a transaction; use
`execute_sql_batch` or a typed transaction for atomic groups. An operation
error aborts the typed transaction even if the caller catches it.

[Architecture](docs/architecture.md) · [Security](SECURITY.md) ·
[AGPL-3.0-only](LICENSE). The storage crates have separate licenses.
