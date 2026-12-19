# OmenDB architecture

**Work in progress.** The [server](../README.md#run-the-server) runs a subset
of SQL against local storage. It uses SeerDB’s generation-based engine, not the
experimental `vnext` runtime. Queries can materialize whole tables and contend
on database-wide locks. See the [known limitations](gap-register.md) and
[wire compatibility matrix](pgwire-compatibility.md) for current behavior.

## Design goal

One application database should handle transactions, reporting and search
without requiring the application to synchronize separate stores. For example,
move an issue between projects, change its text and replace its embedding in
one transaction. At a snapshot that includes the commit, the old project must
lose that issue from its list, counts, text results and vector results together.
An older snapshot must not mix old rows with new index entries.

The diagram shows the **target**, not four shipping engines.

```text
                  SQL clients / Rust API
                            |
              catalog, permissions and plans
                            |
              execution at one read snapshot
                /       |        |       \
           row keys  columns  vectors  postings
                \       |        |       /
              SeerDB transactions and recovery
                            |
               local storage first; object
                 storage a later target
```

## Engine boundaries

- **OmenDB** owns SQL semantics, permissions, catalog, constraints, row and
  index encodings, query planning, execution and process budgets. PostgreSQL
  wire support is an interoperability choice, not a promise of full PostgreSQL
  compatibility.
- **[SeerDB](../crates/seerdb/docs/architecture.md)** owns transaction state,
  snapshots, conflict detection, durable decisions, storage allocation,
  checkpointing, history and recovery. It does not interpret SQL.
- **[durable-fs](../crates/durable-fs)** provides filesystem primitives, not
  another transaction log. Dependencies run from OmenDB to SeerDB to durable-fs.

Separate physical layouts do not imply separate commit decisions. Canonical
rows, required indexes and catalog changes commit together. Derived indexes
must match the source, schema and requested snapshot. If coverage is incomplete,
apply all missing changes, use an exact fallback, wait or refuse the query.
Approximate vector ranking never relaxes permissions, filters or deletes.

## What comes first

1. **Reliable single-node transactions.** Verify concurrent reads and writes,
   rollback, restart, backup and restore through real clients. A durable decision
   survives disconnect. Acknowledge success only when all effects are readable
   through the contiguous committed prefix. Recovery needs a complete checkpoint
   and the required log and history, not just the newest page.
2. **Bounded execution.** Scan incrementally rather than copying whole ranges.
   Account for batches, retained versions and slow consumers. Reserve enough
   capacity for commits and recovery while reports run.
3. **Integrated analytics and retrieval.** Establish exact results over visible
   rows first. Add columnar layouts, postings or approximate indexes where they
   improve measured workloads without changing transaction semantics.

Local storage must work without a network service. Future object-backed storage
must distinguish the durable journal, checkpoint data and disposable caches.
A local journal containing the only copy of acknowledged writes is not a cache.
Object storage alone does not provide failover or distributed transactions.

These priorities are not a release schedule. The SQL isolation default and
physical layouts remain open; serializable execution is the reference for
correctness checks. See the [runbook](runbook.md) for supported operations.
