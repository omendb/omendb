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

## Resident process-loss checks

The [resident tests](../src/vnext/resident/tests/) exercise the bounded
`vnext::ResidentDatabase` path. Run the near-capacity recovery schedule with:

```sh
cargo test --locked -p seerdb --lib near_full_sparse_map_survives_repeated_replay_and_repack_loss
```

This fills 494 of 512 pages, interrupts checkpoint and epoch selection,
and repeatedly exits after materializing the recovered buffer but before
reclaiming files. It checks selected map contents, arena and log lengths,
reopen, deletion, repacking and another maximum-size write. Stable file
lengths do not establish physical block usage or progress on a full device.

For related schedules, `recycle` covers suspended scans, deletion churn and
file reuse; `maintenance` covers pressure and reader pins; `group_flush::pruning`
checks persisted history links and writer reads. The frame and read counters
measure work, not latency or physical I/O.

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
