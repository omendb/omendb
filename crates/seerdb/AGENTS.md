# SeerDB kernel

[Architecture](docs/architecture.md) defines the kernel boundary. Ordered and
typed access must share one transaction, log and recovery authority.

For commit/certification, MVCC, record admission, buffer materialization,
checkpoint/recovery or GC changes, load
[qualification](../../.agents/skills/vnext-qualification/SKILL.md).

Test the affected runtime. `cargo test -p seerdb --lib vnext:: --locked`
selects only experimental unit tests; it does not exercise the serving path.
See [fault and device harnesses](docs/qualification.md) for additional checks.
