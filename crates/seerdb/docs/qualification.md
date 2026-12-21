# SeerDB qualification

Run from the workspace root. Test the [runtime](architecture.md) that changed:

```sh
cargo test --locked -p seerdb --all-features --all-targets
cargo test --locked -p seerdb --lib vnext::
```

The second command selects only replacement-kernel unit tests. Neither
command qualifies SQL or device durability. Follow the [qualification
skill](../../../.agents/skills/vnext-qualification/SKILL.md) for integrated
failure schedules. Record revision, runtime, platform, commands and outcomes.

## Generation-based engine

From `crates/seerdb/`, generate and replay a deterministic reference-model
trace covering retained reads, maintenance, verification and reopen:

```sh
out=$(mktemp -d)
cargo run --locked --example seerdb_qualification -- --trace-output "$out/trace.jsonl"
cargo run --locked --example seerdb_conformance_replay -- "$out/trace.jsonl"
```

- `tools/dbnext_conformance_gate.sh TRACE FAILURE_SCHEDULE` requires separate
  R0 inputs. See also the [fuzz targets](../fuzz/README.md).
- On Linux, `tools/linux_syscall_faults.sh` injects libc failures and
  `tools/linux_syscall_crashes.sh` kills a paused process. Check that the
  interposer covers the actual I/O calls. Neither simulates power loss.
- For real ENOSPC, set `SEERDB_ENOSPC_ROOT` to a dedicated size-limited Linux
  filesystem and run `cargo test --locked --all-features --test real_enospc -- --ignored`.
- Run `tools/linux_power_loss.sh` only on a disposable privileged Linux host
  with loop devices, dm-log-writes and replay-log. Set `SEERDB_POWERLOSS_ROOT`
  and `SEERDB_POWERLOSS_ARTIFACTS` to dedicated work and output directories.
  Missing prerequisites are not a pass.
