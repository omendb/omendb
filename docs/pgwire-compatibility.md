# PostgreSQL wire compatibility

OmenDB supports PostgreSQL clients for a subset of SQL. It is not a drop-in
PostgreSQL server. CI compares representative queries with PostgreSQL 18.6
in `tests/postgres_oracle.rs`. See also `tests/pgwire_server.rs`
and `tests/transaction_controls.rs`.

## Sessions

- Simple Query and extended Parse/Bind/Describe/Execute are supported.
  Describe checks current grants without executing the statement. Schema
  changes invalidate prepared statements other than transaction controls
  (`0A000`). Unresolved parameter types fail with `42P18`.
- Data statements in a simple Query message share an implicit transaction
  unless explicit controls divide it. Send DDL alone outside a transaction.
  Drop referencing tables before referenced tables.
- Use plain BEGIN, COMMIT and ROLLBACK. Isolation selection, read-only
  transaction modes, chaining and savepoints are unsupported. A failed
  block rejects ordinary statements (`25P02`); COMMIT reports ROLLBACK.
- Immediate foreign keys must hold at statement completion. SQL RESTRICT
  violations return `23503`, not PostgreSQL's `23001`. Error mapping is
  incomplete. Native deferred constraints have no SQL dump equivalent.
- No TLS termination, COPY, replication, notifications, incremental portal
  execution or full session settings. Do not rely on session identity
  functions for authorization. See [authentication](runbook.md#principals-and-grants).

## SQL workload coverage

The wire suite exercises the supported bounded SQL overlap, including:

- single-table projection, aliases, arithmetic, parameters, `IN`, `BETWEEN`,
  `NULL`, `DISTINCT`, ordering, and pagination, including typed scalar
  comparisons, ranges, and aggregates over the typed columns;
- inner, non-equi, cross, left, right, and full joins, including `USING` and
  `NATURAL JOIN`;
- scalar, `IN`, and `EXISTS` subqueries; grouping and aggregates; set
  operations; and schema-qualified public names;
- `INSERT`, `INSERT ... SELECT`, `UPDATE`, `DELETE`, `RETURNING`, `UPDATE ...
  FROM`, and `DELETE ... USING`; and
- schema publication, including multi-operation column rewrites and dropping
  self-referencing tables, and schema-qualified public names exercised against
  the seeded durable catalog.

`UPDATE` cannot change a primary-key value. Tables without a primary key
use hidden row IDs. A transaction can allocate at most 2²⁴ such IDs across
all tables. Once the database transaction ID reaches 2⁴⁰, inserts into
these tables fail rather than reuse an ID.

Explicit window frames, named windows, GROUPING SETS and general index
expressions are unsupported. Window functions operate before LIMIT/OFFSET;
ordered default frames end at the last peer. Arithmetic expression indexes
do not imply index access for equivalent SQL predicates. Check EXPLAIN.
Do not rely on SET NOT NULL, constrained type changes or appended non-null
defaults for migration.

## Scalar value types

In addition to integers, booleans and text, the preview supports FLOAT8,
DATE, timestamp without time zone, UUID and bounded NUMERIC. Decimal
arithmetic uses checked i128 intermediates, not arbitrary precision.
NUMERIC precision and scale modifiers are not enforced. Unsigned 64-bit
columns dump as NUMERIC(20,0). Float equality keys normalize signed zeros
and NaNs; stored row bits are preserved.

## Aggregate result limits

`SUM` returns NULL without non-NULL inputs, including all-NULL groups and window
frames. Integer sums retain the argument's signed or unsigned 64-bit domain;
running-total overflow fails with `22003` and aborts the transaction, rather than
clamping or wrapping. There is no automatic widening to PostgreSQL's
`SUM(bigint)` result type, `NUMERIC`. `AVG` currently returns `FLOAT8` for all
numeric inputs, unlike PostgreSQL's exact numeric average for integer and
numeric inputs.

## Resource limits

The persistent server limits connections and checks cooperative deadlines
and estimated result payloads. The standalone `serve()` helper does not
enforce the same connection bound. Cancellation cannot interrupt all storage
work. Scans may materialize whole tables, analytical batches may rescan
prefixes and aggregation can grow unbounded state. Result limits apply
after materialization; they do not cap execution memory or isolate tenants.
