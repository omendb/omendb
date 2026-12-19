# Changelog

All notable changes to OmenDB are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) with Cargo's pre-1.0 conventions.

## [Unreleased]

### Added

- Persistent `omendbd` PostgreSQL-wire daemon with durable open/create,
  bounded connection admission, connection and query/describe operation status
  counters, explicit shutdown, and database close on shutdown.
- `pgwire_server::RunningServer` and `ServerConfig` for embedding the same
  persistent server lifecycle in a Tokio application.
- PostgreSQL `CancelRequest` routing into cooperative database operation
  controls, including cancellation-aware autocommit and wire transaction
  checkpoints, cancellable lock waits, and server-tracked blocking workers.
- Bounded embedded SQL batch execution:
  `RelationalDatabase::execute_sql_batch`,
  `execute_sql_batch_with_params`, and the session equivalents, each one
  atomic transaction with a 1,024-statement limit.
- SQLite differential test oracle covering the supported SQL subset,
  including a randomized insert/update/delete trace.
- Property tests for row-envelope and row-identity encodings (roundtrip,
  truncation refusal, corruption detection).
- Operator runbook (`docs/runbook.md`): health checks, verification,
  maintenance, recovery-required reconciliation, platform/filesystem
  assumptions, and current diagnostic/quota semantics.
- Development PostgreSQL wire compatibility matrix
  (`docs/pgwire-compatibility.md`) listing tested protocol/authentication/
  authorization behavior and explicit compatibility gaps.
- Reproducible single-client OLTP baseline `examples/alpha_oltp.rs` with
  workload metadata, latency percentiles, peak RSS, and SQLite comparison.
- Peak-RSS reporting in the benchmark JSON output.
- Primary-key fast path for SQL `SELECT`/`UPDATE`/`DELETE` equality
  predicates, including AND-composed composite keys.

### Changed

- PostgreSQL-wire syntax errors now map to SQLSTATE `42601`; parameter-shape
  errors map to protocol violation `08P01`; undefined tables and columns map to
  `42P01` and `42703`, respectively; datatype mismatches map to `42804`; division
  by zero, numeric overflow, and not-null violations map to `22012`, `22003`,
  and `23502`. Regression coverage remains alongside the existing `0A000`
  unsupported-feature assertion.
- Persistent wire servers accept an optional cooperative per-statement
  timeout through `ServerConfig` and `--statement-timeout-ms`; expiry maps to
  SQLSTATE `57014`. `ServerConfig::max_result_bytes` and
  `--max-result-bytes` reject estimated response payloads above the configured
  bound with SQLSTATE `54000`; this does not yet bound execution memory.
- Wire grant analysis now includes tables referenced by scalar, `EXISTS`, and
  `IN` subqueries in expressions, preventing a grant on an outer table from
  bypassing authorization for nested reads.
- Seer read views are cached strongly and invalidated under the publication
  lock; transaction begins capture frontier and view atomically, removing a
  race that surfaced as spurious `StorageSnapshotUnavailable` under
  concurrent writers. Read-only throughput improved roughly an order of
  magnitude on cached workloads.
- SQL three-valued logic fixed for `IN`/`NOT IN` against NULL-containing
  lists; `DISTINCT` now applies before `LIMIT`/`OFFSET`, matching
  PostgreSQL semantics.

### Removed

- Unused preview Rust APIs for packed pages, fault injection, `Mutation`,
  `StorageIdentity` and `DbError::InjectedFailure`. The relational server uses
  SeerDB for persistence. No database files or recovery formats changed.

- Orphaned `format-current` fixtures and benchmark helpers for retired backends.
- The throwaway `pgwire_serve` demo; use `omendbd` for client smoke tests.
- The one-off `facade_wave_probe`; use the tier probes for engine, SQL,
  and wire-path comparisons.
- Legacy R-milestone diagnostic examples (`r0_*`, `r1_replay`, `r2_replay`,
  `seer_r*`, `runtime_mix`, `project_r2_replay`) and their orphaned
  fixtures; superseded by the integration test suites.

## [0.1.0-alpha.1] - Unreleased

Reserved relational alpha line. It is not yet published or release-ready;
see the README and known limitations for the current preview status.
