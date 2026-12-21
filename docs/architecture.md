# Architecture

The PostgreSQL wire adapter and Rust API share OmenDB's catalog, constraints,
row and index codecs, SQL planning and execution. The server runs synchronous
database operations on blocking workers. Database-wide locking can serialize
unrelated writes. See [preview limits](pgwire-compatibility.md).

`src/seer_direct.rs` maps relational objects to trees in SeerDB's
`TransactionDatabase`. Catalog, row and required index changes use the same
transaction authority. [SeerDB](../crates/seerdb/docs/architecture.md) owns
storage, snapshots, publication and recovery. Its experimental buffered
runtime does not serve SQL. [durable-fs](../crates/durable-fs) supplies
filesystem primitives.

The preview does not provide integrated vector or full-text search,
replication or point-in-time restore.
