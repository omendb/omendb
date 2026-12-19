# durable-fs

Filesystem durability primitives for [SeerDB](../seerdb). This crate
handles file and directory synchronization and atomic file replacement.
The database owns commit decisions, recovery and acknowledgment policy.

## What it provides

| Primitive | Purpose |
|---|---|
| `SyncClass` | `DeviceBarrier` (default) or `KernelBarrier`; see platform differences below. |
| `sync_file_data(file, class)` | Class-selected data sync. POSIX `fdatasync` explicitly covers the file-size metadata needed to read data back, so append-shaped WAL barriers are correct with either class. |
| `sync_file_all(file, class)` | Class-selected full sync. Publication paths, and any sync that must cover a `set_len`. |
| `fsync_dir(path)` | Make one directory's entry changes durable. Always the strongest barrier — directory syncs sit on publication paths, never per-append. |
| `fsync_dir_chain(path)` | Walk to the root, syncing every ancestor a `create_dir_all` may have created. |
| `atomic_write(path, data)` | Buffered atomic publication: `.tmp` sibling → sync → rename → parent dir fsync. Compose `sync_file_all` + `std::fs::rename` + `fsync_dir` for streaming payloads. |

## Barrier selection

On macOS, `DeviceBarrier` requests `F_FULLFSYNC`; `KernelBarrier` uses
ordinary filesystem synchronization and can leave a power-loss window.
On Linux the classes use the same filesystem barriers. Actual guarantees
depend on the filesystem and device honoring those requests. Process-kill
tests alone do not establish power-loss safety.

## Use

Developed in the OmenDB workspace as an independent Apache-2.0 crate.
SeerDB uses a workspace path dependency. Other repositories can select
`durable-fs` from `https://github.com/omendb/omendb` with a pinned Git revision.

```rust
use durable_fs::{SyncClass, sync_file_data};
```

Run `cargo test -p durable-fs` from the workspace root. The crate supports
Rust 1.88; consumers may require a newer compiler. Directory synchronization
always uses the strongest barrier. Consumers own buffering, policy, metrics,
and failure injection.
