# Running the preview

Use a local filesystem with reliable file and directory sync and one
process per database directory. Do not use network mounts or edit database
files. Start on loopback as shown in the [README](../README.md#run-the-server).
Ctrl-C drains the server and closes storage. When embedding, await
`RunningServer::shutdown` to observe close errors.

`--max-connections` limits sessions. `--statement-timeout-ms` and
CancelRequest are cooperative. `--max-result-bytes` limits estimated result
payload, not working memory. Inspect `RunningServer::status()` for admission
and operation counters. The server does not encrypt traffic.

## Equality-key format upgrades

New histories use the `ODC3` relational envelope, which declares shared bounded
arithmetic for scalar SQL and expression-index keys. Mixed signed/unsigned
integer expressions now retain exact, bounded signed results; mixed float
expressions preserve operand order. Float equality keys still normalize signed
zero and all NaN payloads; stored row values retain their original IEEE-754 bits.
Primary keys, secondary indexes and foreign-key probes share this encoding.

An `ODC1` history is refused if its schema can produce float equality keys:
float primary-key columns, float index-key columns, or index expressions with
float operands or mixed signed/unsigned integer arithmetic. Refusal applies even
to empty affected tables and does not rewrite the catalog. Unindexed float row
columns, integer keys and homogeneous integer expressions remain readable. Float
partial-index predicates alone do not change key encoding.

Both `ODC1` and `ODC2` histories are also refused when an arithmetic index
expression references columns of different types, including nested expressions.
Their persisted keys may differ under the repaired arithmetic. This conservative
schema check applies even to empty tables. Homogeneous expressions and separate
composite key parts do not trigger this additional refusal. An unaffected history
keeps its envelope during ordinary row and authorization writes; its next schema
publication atomically writes `ODC3`. Previous binaries refuse that new envelope.

For an affected history, keep the original directory and binary available. Export
with the previous binary and restore with the new binary into a fresh directory,
using the [logical backup procedure](#backups). Review the script against the
[known conversion limitations](pgwire-compatibility.md#scalar-value-types) before restoring. Exports from
older binaries can omit FK delete actions; correct those definitions explicitly.
Restore rejects conflicting logical duplicates and out-of-range expression
results rather than dropping rows; resolve those values explicitly and retry in
another fresh directory. A failed restore may leave committed chunks and is not
a usable migrated database. Validate the result and reprovision native authorization before serving
it. There is no automatic in-place conversion.

## Principals and grants

The native catalog owns principals, opaque credentials, table grants and an
explicit database-administration capability. A new principal has no privileges.
Write access includes reads, but does not permit DDL. A table named `*` is not an
administration grant. SQL `CREATE ROLE` and `GRANT` are not implemented; use the
trusted Rust API. There is no provisioning CLI.

For a persistent database, stop the daemon and open its existing path from a
trusted Rust program built with the `pgwire` feature. For example, provision an
operator with explicit administration:

```rust
use omendb::{RelationalBackendConfig, RelationalDatabase, pgwire_server};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut database =
        RelationalDatabase::open(RelationalBackendConfig::new("./omendb-data"))?;
    let password = std::env::var("OMENDB_PASSWORD")?;
    pgwire_server::provision_wire_user(&mut database, "operator", &password)?;
    pgwire_server::provision_wire_admin(&mut database, "operator", true)?;
    database.close()?;
    Ok(())
}
```

For table-only access, use
`provision_wire_grant(&mut database, "app", "accounts", true, false)` after creating
that principal and table. Password rotation preserves the principal's identity
and grants. The transaction APIs can publish principal, credential, grant and row
changes together. Direct native database access is a privileged host interface;
do not expose arbitrary native operations to untrusted callers.

Grants follow principal and table incarnations: rename preserves them, but
reusing a dropped principal name or table name/ID does not transfer access.
Describe and execution check current committed authorization even inside an
older data transaction. Revocation does not cancel already-admitted work or
reauthorize its commit. A later authorization error aborts the block's staged
changes; rollback and failed-block cleanup remain available.

Histories created before native authorization remain readable through the
trusted native API, subject to the equality-key format checks above, but serving
refuses missing authorization state. The old
`pgwire_auth` and `pgwire_grants` tables are not imported: their name-based grants
cannot identify the intended object incarnations safely. Inspect the intended
policy, explicitly remove those legacy tables through `apply_schema_mutations`,
then call `initialize_authorization()` on an uninitialized history and reprovision
credentials and grants. Initialization refuses existing or malformed state and
never silently deletes legacy tables. Close the native handle before restarting
the daemon. Keep the database on loopback until provisioning is complete.

## Recovery-required handling

An ambiguous publication (`RecoveryRequired`, or errors classified
`TransactionErrorClass::ReopenRequired`) leaves exactly two possible durable
outcomes: the transaction committed, or it did not. There is no partial
state. The reconciliation procedure is:

1. Stop issuing operations on the handle; close it (a close error still
   consumes the handle).
2. Reopen with the same `RelationalBackendConfig`.
3. Reconcile using application-owned idempotency evidence written atomically
   with the operation. Re-reading ordinary rows is not generally proof of the
   outcome: later updates/deletes can hide a committed effect. Do not retry an
   unresolved operation merely because an expected row is absent.

Transactions publish atomically through SeerDB's group-commit lane, but a lost
acknowledgement does not tell the caller which outcome occurred. The preview has
no general reconnect-safe outcome token; application-level idempotency and
explicit reconciliation remain the caller's responsibility.

## Backups

Stop the daemon first. Use a fresh destination and check both commands:

```sh
cargo run --bin omendb-tool -- dump --path ./omendb-data --output backup.sql
cargo run --bin omendb-tool -- restore --path ./restored-db --input backup.sql
```

Logical dumps contain supported schema, rows, indexes and foreign keys.
They exclude principals, credentials and grants. Reprovision access before
serving restored data. Native deferred constraints cannot be dumped. Check
[conversion limits](pgwire-compatibility.md#scalar-value-types).

Restore adds to an existing database and can leave earlier chunks committed
on failure. Correct the cause and retry in another fresh directory. Verify
the restored schema and application data. Never treat a live directory copy
as a backup.
