# SeerDB

SeerDB is OmenDB’s local transaction and storage kernel. The SQL server uses
`TransactionDatabase` for fixed snapshots, ordered scans, conflict checking
and atomic multi-tree commits. The underlying `DB` manages durable generations,
retained snapshots, maintenance and WAL recovery.

The WAL-first buffered ordered runtime in `vnext` is under development.
It does not serve SQL.

[Architecture](docs/architecture.md) · [Qualification](docs/qualification.md) ·
[Apache License 2.0](LICENSE)
