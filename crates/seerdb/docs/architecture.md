# SeerDB architecture

[OmenDB](../../../docs/architecture.md) owns SQL, catalog semantics, constraints,
row and index codecs, and query execution. SeerDB owns transactions, ordered
storage and recovery. It uses durable-fs for filesystem operations. Rows,
required indexes and catalog changes share one transaction decision.

## Serving path

`TransactionDatabase` stages writes privately against a fixed snapshot.
Reads resolve current records and before-images using transaction status.
Group commit publishes validated changes through the generation-based `DB`.
The engine writes pages out of place and uses manifests and committed WAL
records for recovery. Retained snapshots constrain reclamation.

## Replacement under development

`vnext` implements private write sets, WAL decisions, installation into
buffered ordered trees and a contiguous visibility frontier. A durable
decision alone does not make a transaction readable. Acknowledgement requires
all its effects to be readable through that frontier. Restart requires a
complete checkpoint and the required committed log and history, not just
written pages. These are [qualification](qualification.md) requirements,
not a claim of serving readiness.

`vnext::ResidentDatabase` exercises process-loss recovery from a physical
checkpoint. The experimental RD11 format logs installed page images and object
metadata separately from the commit or abort that names their digest. A
split survives cancellation, but the owner's rows and newly created objects
stay invisible. After validating the tree graph and required undo, reopen treats
a complete final installation without an outcome as aborted. It can serve
reads without growing the WAL. Repeated opens recover the same loser from
the verified end of the log.
The selected format fixes the page size. Open and offline recycling check
the manifest and arena header before allowing WAL or undo tail repair.
Earlier resident formats are rejected, not upgraded.

`checkpoint()` captures a complete WAL frame boundary without draining the
writer. It replays the suffix since the previous base into a private map,
forces the WAL through the cut and replaces `resident.base` by synced rename.
The file contains a complete placement map, directory, undo watermark
and separate digests of the covered WAL and undo prefixes. If the cut ends
inside a transaction, replay resumes at its installation. Only restart
can classify a missing terminal outcome as an abort.
The returned decision prefix can lead live visibility and is not an ACK.

Live checkpoints hash covered WAL bytes in chunks. Exclusive startup
validates every covered frame as it hashes the same bytes, then decodes
the replay suffix in the same pass. A crossing installation is applied
from the bytes checked against the digest. Only startup may trim an
incomplete uncovered frame, after replay and undo verification succeed.
The digest is independent of the frame CRC32Cs: repeating that CRC over
complete frames would not distinguish equal-length replacements. This
checks consistency, not authenticity. Open rejects a frame larger than
the maximum installation before allocating its payload or trimming a
torn tail. The resident reader reuses scratch for frames up to 64 KiB.
For larger installations it hashes the original frame, verifies its CRC and
compacts the images in the same allocation. Reading the outcome no longer
keeps a separate frame-sized scratch allocation alive. These bounds limit
WAL scratch space, not the replay page map or the number of bytes read.

Restart requires the selected base, including for a new empty store. It
never promotes a scratch build or silently falls back to an older base.
The selected WAL segment is mandatory. Its checkpoint anchor detects a
missing covered prefix, but an intact earlier store or a cleanly removed
suffix beyond the anchor can look like a valid earlier end. Ordinary
`open` and `recycle` have no independent evidence of later progress.

`ResidentReader::recovery_floor()` pairs its visible commit sequence with
the store incarnation. A caller that retains this pair independently must
supply its highest trusted cut on every recovery path, including offline
maintenance. Use `ResidentDatabase::open_at_least` or `recycle_at_least`.
A foreign store fails identity validation. If the verified checkpoint and
WAL recover fewer commits, `RecoveryBehind` reports both cuts before
trimming either torn tail, sealing an abort or reclaiming files. Stop for
loss recovery rather than retrying without the floor. A pending installation
without a committed outcome never advances the recovered cut.

This check assumes a single unforked history. A floor survives epoch rotation
but cannot distinguish divergent copies with the same identity and cut, or
detect loss above the retained cut. SeerDB neither stores the floor externally
nor waits for it before ACK. Process-loss tests do not establish protection
against media rollback.

Checkpointing reuses unchanged page images and writes changed pages out of
place in `resident.images`. The arena has 1,024 slots: enough for a complete
replacement without overwriting any of the 512 selected pages. Only the
selected map pins slots. A partial unselected image is disposable. Each
reference binds the exact image checksum; restart also checks store, page,
offset and WAL/undo coverage. Image sync precedes map publication.

Each installation binds the durable undo watermark and a running digest
of the exact predecessor payloads. Starting with 32 zero bytes, each step
computes SHA-256 of the previous digest followed by one encoded record
in version order. The writer uses the bytes it appended, before staging
a follower. Replay verifies the digest before accepting the installation,
including a terminal loser. This prevents a valid but stale before-image
from changing the value recovered after an abort.

Open checks the digest at both the rollback seed and the selected cut,
along with covered overflow dependencies, during the undo index scan.
The scan uses a 64 KiB read buffer and reuses one frame buffer. It still
decodes and hashes every complete frame. For frames beyond the map, it
keeps only the running digest, owner, install identity and optional overflow
checksum. Replay checks these against each installation and its preceding
page state, including overflow pages introduced after the map. This avoids
a second undo read without retaining inline values. The temporary list
is limited to 32 entries per remaining installation (4,096 at most),
including any unreferenced final batch.

Tree validation reads page images directly from the replay map. It checks
reachability, ordering, fences, owners and overflow references without
building a temporary buffer pool. Open and offline recycling validate the
final replayed trees before repairing either WAL or undo tails. Valid frame
checksums alone cannot prove that a root reaches all its pages. Startup
reuses the checked directory and transfers the image allocations into empty
live frames. These pages still need to be
written to scratch before eviction. Scratch is never a recovery source.

Live checkpoint and rotation revalidate the prefix in one pass, reading
at most 64 KiB per lock acquisition and checking records after releasing
the lock. They read later frames by ID against the live index. Work still
grows with the covered history.

The in-memory undo index keeps each frame's end offset and running digest
from append or open. An indexed read uses the preceding boundary to locate
and verify one frame, even after rotation unlinks the file. A valid frame
checksum alone cannot establish that the payload still matches the one
indexed for this version. The index is rebuilt on open, never a substitute
for the durable anchors.

The compact map is rewritten in full. An ordinary checkpoint retains
the epoch's WAL and undo and does not extend the installation budget.

On exclusive reopen or offline recycling, recovery verifies the selected
history and page graph and syncs the selector directory before reclaiming
either adjacent epoch's WAL and undo files. It also removes stale
`resident.build` and `resident.reserve` files. An error stops recovery;
a retry can finish a partially removed pair without another rotation.
A staged successor cannot perform this cleanup.

`ResidentDatabase::recycle(path)` requires a closed store. Under the same
exclusive directory lock it validates the selected state and builds a new
epoch. Both offline recycling and direct live rotation can consume a terminal
loser without appending to the old WAL: the selected successor records the
last owner and rollback state. No snapshots survive offline recycling.
Frozen heads no longer need undo. For an aborted head, the new undo file
keeps just its surviving value, if any. This avoids enlarging the
leaf entry when the predecessor is larger than the aborted value.

An open writer can instead call `rotate(budget)` with exclusive mutable
access. This pauses writes and refuses an outstanding worker request.
`reader()` returns an owned, read-only snapshot that can continue scanning
during rotation and subsequent writes. It pins the old buffer, spill,
statuses and undo file, not checkpoint slots or the writer's WAL.
After selection the old writer closes its WAL before the successor
reserves write capacity. On APFS, when a reader pins the retired epoch,
the writer tries to move preallocated undo space beyond EOF to the
closing WAL. Both files are already unlinked. A busy undo file or failed
transfer leaves cleanup to the last close without delaying selection or
invalidating the handoff. The undo prefix and spill stay available until
the last reader releases them. Readers keep the directory locked even
after the writer closes. A second retirement returns
`EpochPressure` while the previous epoch remains pinned.
A direct `ResidentDatabase::snapshot()` borrows the writer and cannot cross rotation.

Rotation stages the new map and starts an idle worker before renaming the
map. A staging failure leaves the writer usable. An error or unwind during
the switch fences the old writer until reopen.

The new WAL seed binds the installer high-water mark and a digest of the
remapped history. The segment number advances, so LSNs, commit sequences
and installer IDs never restart. All checkpoint images are replaced out of
place before the manifest selects the new WAL and undo files. Only then
can the old files be removed. An interruption may leave a neighbouring
epoch; reopen follows only the selected manifest. Retrying a completed
handoff without further installations finishes cleanup without rotating
again. This needs temporary space for both generations.

Both handoffs repack validated trees in key order, building leaves and
then parent levels with new dense page IDs. The old layout remains valid
for its own readers. If the new separators would require more pages, that
object keeps its original layout. Ordinary checkpoints never renumber pages.

Resident point reads and target rechecks return `None` for an absent key,
whether deleted or never inserted. An empty value is still present. The
underlying MVCC reader distinguishes a deletion so it can stop before
older versions. Only a complete epoch handoff can drop that boundary:
old readers keep their own histories, and the successor has no older
version to expose. An aborted delete still needs its prior value; an
aborted reinsert over a deletion needs neither record. Repacking can
remove a whole provisional tree. A committed object that loses its last
key keeps its creation sequence and a single empty leaf.

`checkpoint_with_budget` charges the full map and each replacement image,
including writes to reused slots. `recycle_with_budget` charges all images
plus the new WAL and undo files, including headers. Both return
`CopyPressure { required }` before copying if the encoded size exceeds
the per-attempt limit. A refusal leaves the selected map and replay floor
unchanged. Even a zero-budget checkpoint can first seal a recovered abort.

For blind writes, `commit_with_maintenance(writes, budget)` can perform
one maintenance operation before dispatch.
It checkpoints for pinned WAL debt alone. If installation slots or page
grants run out, it rotates instead, which also clears replay debt. It
checks the batch against the repacked directory and free pages before
copying the successor. The worker rechecks admission and owns the only
write attempt. The copy budget does not cover write reservations. If
WAL growth, undo growth or checkpoint rearming is refused after rotation,
the new epoch remains selected at the old cut. The batch consumes no owner
or commit sequence. A retry on the same handle reuses successful grants;
reopen checks capacity again before writing.

On a direct handle this requires mutable access. `into_shared()` transfers
the same database and worker to a `SharedResidentDatabase`. Shared callers
can request maintenance through `&self`. A nonblocking gate excludes new
write requests through dispatch, not through the WAL sync or reply. Contention
returns `Busy`. An ordinary commit can join an accepted leader. A shared
`current()` guard permits epoch-local operations such as rechecks and
checkpoints; release it before requesting maintenance. An unwind with the
exclusive gate held fences the shared handle until reopen.

To avoid racing each new group for an idle window, a shared caller can use
`commit_after_drain(writes, budget, timeout)`. One request reserves the next
turn. New access guards, commits and competing maintenance requests get
`Busy`. Existing guards retain their rights until released. The request
waits for them and any remaining group, then plans against the resulting
state. It holds no preparation slot or installer identity while waiting.
`WaitTimeout` releases the turn without dispatch or copying. The timeout
does not bound maintenance or the accepted write. A pinned retired epoch
can still cause `EpochPressure`.

Shared `reader()` and `snapshot()` views pin their original epoch without
holding the gate. New views can enter during drain, throughout a WAL-only
checkpoint and while rotation validates and stages a successor. Rotation
closes this read path before selector publication, or on staging failure
or unwind. New views return `Busy` during the switch. After rotation the
view stays readable, but a conditional commit returns `SerializationFailure`
before preparation, even when the
visible cut did not change. The successor has its own certification history.

Ordinary commits do not run maintenance. `RotationRequired` means rotation
may help, not that the batch will fit. `BatchTooLarge` means the batch's
worst-case grant exceeds even an empty store. `PagePressure` means the
retained data leaves too little room in a fresh or proposed epoch. Retry
with a smaller batch or reduce the live set before requesting another copy.

Before admitting a write group, the writer reserves the full image arena
and a maximum-size manifest in `resident.reserve`. A checkpoint can move
that file to `resident.build` only while the writer is idle and its replay
floor reaches the current WAL end. The next group must replace the reserve
before installation, even if publication is still underway. A checkpoint
that crosses or misses a write needs its own space. Neither temporary name
is restart authority.

This protects one ordinary checkpoint attempt, not a second attempt or a
new epoch's WAL and undo. The encoded byte limit is not a filesystem quota:
it excludes block rounding, metadata and copy-on-write costs. A reservation
does not guarantee that I/O will succeed or that space survives a crash.

Two callers can prepare bounded private batches concurrently. Preparation
checks every input and copies the last write per object and key, preserving
its original ordinal. It takes no snapshot or installation ID. One worker
per open store owns installation through publication. Dropping either reply
does not cancel the work. Closing the handle drains the worker before
releasing the store lease. Worker failure fences the handle for reopen.

During the first installation, a second `commit` can hand off a disjoint
batch. The installer never waits to fill a group. Overlapping keys, a closed
group or a contending `commit_cancellable` return `Busy`. Each member keeps
its own installation and outcome frames. The installer samples cancellation
after appending the first installation. It finishes both batches' tree work,
undo sync and image encoding before appending the first decision. One WAL
sync covers both, followed by one visible-prefix advance.

`ResidentSnapshot::commit` consumes a snapshot and checks the objects it
read. Each point, gap, range or creation check observes the entire object,
even if it was absent. A later write anywhere in that object can cause
`SerializationFailure`; retry from fresh reads. Blind writes alone do not
register reads. This is a kernel contract, not SQL isolation.

For a conditional mutation, `db.waiter().recheck(object, key, timeout)`
waits for the current write intent and reads only that target at a fresh
cut. Use a stable row identity. The original scan keeps its cut. Re-evaluate
the predicate and assignment, then commit through the returned recheck to
certify the target's object. It does not certify unrelated statement reads
or hold a lock through the caller's computation.

At most two callers park without an owner, preparation slot or page pin.
They wait only on the running group, never on each other. Cancelling a
wait scope or timing out does not revoke a writer. Publication, abort or
fencing wakes waiters to check ownership again. This is not a multi-key
lock manager or a serving SQL isolation guarantee.

The installer screens stale reads before installation and certifies again
before each decision. The second member must account for the first commit
even before publication. A late conflict logs an abort, retains physical
splits and consumes an installation ID but no commit sequence. The next
writer drains terminal owners even if no new installation fits.

The group is not an atomic transaction: process loss can leave only the
first decision complete. Even when the first outcome is missing, the undo
file can contain one unreferenced batch from the second installation.
Recovery trims that tail after validating the prefix, retaining all undo
needed by the last complete installation even if its outcome is missing.

Each resident snapshot leases its cut. `range_batches` borrows that
snapshot and returns up to 64 visible rows per batch, with no page pins
between batches. Registration and cut acquisition share a mutex with the
installer's lease scan. Neither side holds that mutex during page or undo
I/O.

A tentative head keeps its committed predecessor for rollback and readers
arriving before publication. When copying that predecessor to undo, the
installer links it directly to the version visible at the newest older
leased cut, including a tombstone. If no older reader needs a version,
the link ends there. Older readers follow the retained immutable suffix.
This shortens hot chains on overwrite; it does not rewrite the suffix,
reclaim file space or reduce restart's obligation to validate the log.

A retained suffix can still contain expired cuts. For live resident
appends, the undo index also records frozen commit sequences and
predecessor IDs. Point and range readers follow those links in memory
past versions newer than their cut, then read and verify the candidate
frame from the file. They still check visibility and stop at a visible
deletion. Skipped frames are not revalidated by that lookup. Link work
remains linear in chain depth, bounded by the epoch. No lease predates
open or rotation within its own epoch, so the index needs links only for
new writes (at most 4,096 entries), not for the recovered or repacked
prefix. Retired readers keep their original index.

When pruning a chain, the installer uses those links to batch adjacent
frames up to 64 KiB per read. It stops at the requested cut or a gap
rather than reading intervening keys. Unlike a snapshot lookup, pruning
still verifies every traversed frame and checks commit order before
publishing a shortcut. Interleaved chains can still cost one read per
version.

At most two statuses remain live. Before the second member can split a
page, the installer resolves the first member's heads and object creators
to a terminal abort or a projected CSN above the visible cut. Retirement
waits for readers holding raw copies, not for snapshots. Replay resolves
each installation in turn and starts with no live statuses. It streams
the WAL rather than loading the entire segment into memory.

`trim_cache()` writes unpinned dirty pages to an unlinked scratch file
and frees their in-memory payloads. Reads reload the exact checksummed
images, including pending owners. Logical page keys track installation
changes across eviction. A spill is never a recovery input or a checkpoint
image. Trimming is explicit; it does not reclaim logical page grants or
impose an automatic cache target.

RD11 allows 128 installations per epoch including aborts, 32 objects,
32 writes per batch and 512 logical 4 KiB pages shared by trees and values.
Keys may occupy up to 955 bytes and values up to 64 KiB. A combined
key and value of at most 955 bytes fits inline: a quarter of the 4,032
usable bytes, less the 12-byte slot, one-byte tag and 40-byte version
header. This leaves room for a full high fence after splitting.

Larger values use immutable overflow pages. The version header carries
a distinct value tag and a checksum over the install identity and bytes.
The installer ID and original write ordinal address the chunks in order;
the first chunk starts with a four-byte length. Point and range reads
resolve visibility before fetching the payload. A predecessor copied to
undo still addresses the original pages.

Chunks travel in the same installation as the leaf. Replay checks their
ownership, order and completeness. The checkpoint appends explicit chunk
keys and placements after the dense tree map. Ordinary checkpoints retain
even unreachable chunks. Epoch handoff copies only those owned by surviving
committed heads and rollback images. Older readers keep their own pool.

Admission reserves all new chunks, new object roots, one sibling per
level (at most ten) and a new root per distinct effect. A smaller batch
may fit after a refusal.

`create_with_limits` and `open_with_limits` accept per-open `ResidentLimits`.
Admission checks three budgets before each member edits shared pages:

- Owners remain charged until status retirement. With one slot, a joining
  writer gets `OwnerPressure` and can retry alone.
- Cleanup reserves a path, a sibling per level and a promoted root per
  effect, plus all chunks in the capture list, capped at the page limit.
  Folding the first member frees its worklist for the second. A smaller
  batch can avoid `CleanupPressure`.
- Pinned WAL includes bytes since the selected checkpoint's replay floor,
  the proposed directory and worst-case changed pages, and **all** pending
  outcomes. Aborting does not refund logged bytes. A successful checkpoint
  can relieve `WalPressure`, but a crossing installation stays pinned from
  its first byte. This budget does not reclaim physical segment space.

`pressure()` samples the admission limits and current usage without joining the
worker queue. It reports logical page allocations (including cold pages),
WAL and undo lengths, preparation and waiter counts, and the oldest
reader cut and handle count for each retained epoch. The retired epoch
explains `EpochPressure`; its `wal_bytes` is `None` because readers no
longer retain the WAL. File lengths include headers but do not measure
reserved capacity or filesystem blocks.
The report holds no leases. Samples are independent, and busy components
return `None` rather than delaying inspection. A writer sample also shows
remaining installation slots, the cleanup worklist and whether the spare
checkpoint manifest is available. None of these observations grants a write.

Before the first installation on each open or rotation, the writer reserves
future WAL and undo growth without extending either file. Each remaining
installation gets a full directory and an outcome, including abort. Each
effect can rewrite one leaf. Each split allocates a sibling and can rewrite
one parent. Since page IDs are never freed within an epoch, charging two
images per free page **once** covers all structural work, including new
roots. A chunk consumes one free page without rewriting any other chunk.
The installer checks both bounds before appending. A violation after
shared mutation fences the writer.

Undo reserves one maximum frame and index entry per remaining effect
(up to 4,096). The validated rollback prefix and earlier installations
already occupy space. Recovery checks both file bounds. Before planning
a write or capturing a checkpoint, the first caller reserves, appends
and syncs any abort identified at reopen. A reservation refusal leaves
reads available and the operation retryable. An append or sync error
fences the handle until reopen.
Unsupported filesystems cannot accept writes.

On macOS, keep-size reservations add bytes at physical EOF. An unused
tail can survive closing the file or losing the process. For engine files
SeerDB checks the data fork's allocated size on each reservation and
requests only the missing growth in one all-or-nothing allocation.
Resource forks do not count. This does not reclaim earlier excess
allocations or guarantee space after a crash. Device failures, concurrent
rotation with writes and durable page eviction remain unqualified.
