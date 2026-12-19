# OmenDB

**Work in progress · development paused.** OmenDB is an experimental
relational database server written in Rust. Run it locally with disposable
data only. Do not expose it to untrusted clients or rely on it as your
only copy of important data. APIs and storage formats may change.

Today the server supports a subset of SQL, transactions and local persistence
through a PostgreSQL-wire interface. A Rust API uses the same engine.

The [design goal](docs/architecture.md) is one database for application writes,
analytics, vector search and full-text search. A change to a row should be
visible consistently across all four. Integrated search and a columnar
execution path are **not available** in this preview.

## Looking for the embedded vector database?

The `omendb` 0.0.37 packages on npm, PyPI and crates.io are the **legacy
embedded vector database**, not this relational server. Their installation
instructions and APIs do not apply to this checkout. There is no verified
upgrade path from the vector database to this server. Keep an untouched copy
of existing data and use a fresh directory for experiments.

## Run the server

From a checkout with Rust installed:

```sh
cargo run --features pgwire --bin omendbd -- \
  --path ./omendb-data --bind 127.0.0.1:5432
```

The daemon opens or creates the database and closes it on Ctrl-C. New databases
have an explicit loopback-only bootstrap capability. Creating the first native
principal disables bootstrap; deleting users does not restore it. SCRAM users
need explicit table grants or database administration. See the
[runbook](docs/runbook.md) for provisioning and legacy-database initialization.
The server does not terminate TLS.

The current interface supports a bounded SQL subset, transaction blocks,
multiple client sessions, cancellation, and configurable connection, statement,
and result limits. PostgreSQL wire support does not imply full PostgreSQL SQL
or client compatibility. Check the [compatibility matrix](docs/pgwire-compatibility.md)
and [SQL gap register](docs/gap-register.md) before integrating a client.
Data-only multi-statement Query messages are atomic unless explicit transaction
controls divide them. Send DDL as standalone statements outside transaction blocks.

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

`create` requires a directory that does not already exist. Each direct SQL
write is one transaction; use `execute_sql_batch` or a typed transaction to
commit several statements together. A failed row, SQL, or analytical operation
aborts the entire typed transaction, even if its error is caught. Later operations
and `commit()` return `DbError::TransactionAborted`; begin a new transaction to
continue. Statement-level recovery and savepoints are not supported.

Immediate foreign keys must hold before each native operation or SQL statement
succeeds. Multi-row statements and native `commit_batch` calls check their whole
delta; separate SQL statements cannot repair an earlier immediate violation.
Native `DeferredToPublication` constraints allow intermediate violations but
must hold before commit publishes.

Typed transactions retain their catalog alongside their row/index snapshot;
`transaction.catalog()` exposes that layout even after later DDL. Old writers
conflict with schema publication rather than omitting new constraints or indexes.
SQL inside an existing transaction conservatively rejects catalog-generation
changes; start a new transaction.

Float equality keys normalize signed zeros and all NaN payloads while stored rows
retain their original bits. Affected legacy histories require explicit conversion;
see the [format upgrade procedure](docs/runbook.md#equality-key-format-upgrades).

## Backup and restore

Logical SQL dump and restore are available through the bundled tool:

```sh
cargo run --bin omendb-tool -- dump --path ./omendb-data > backup.sql
cargo run --bin omendb-tool -- restore --path ./fresh-db --input backup.sql
```

Dumps preserve supported foreign-key delete actions and refuse constraint timing
that SQL restore cannot represent. Restore creates a missing destination or adds
to an existing one; use a fresh directory for a complete backup.

See the [architecture](docs/architecture.md), [operational runbook](docs/runbook.md),
and [kernel qualification procedures](crates/seerdb/docs/qualification.md) for
design, recovery and available checks.

## Development

```sh
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo test --workspace --all-features --all-targets
cargo clippy --workspace --all-features --all-targets -- -D warnings
```

OmenDB is [AGPL-3.0-only](LICENSE). SeerDB has its own license under
[`crates/seerdb`](crates/seerdb). Report vulnerabilities according to
[SECURITY.md](SECURITY.md).
