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

`vnext::ResidentDatabase` exercises process-loss recovery from an empty
base. The experimental RDB3 format logs installed page images and object
metadata separately from the commit or abort that names their digest. A
split survives cancellation, but the owner's rows and newly created objects
stay invisible. A complete final installation without an outcome is sealed
as aborted on reopen, after validating the tree graph and required undo.
RDB1 and RDB2 stores are rejected, not upgraded.

Only the latest installation needs a live status. Before the next writer
can split pages or copy records to undo, it resolves changed heads and
object creators to a commit sequence or a terminal abort. Retirement waits
for readers holding raw copies, not for snapshots. Replay resolves each
installation in turn and starts with no live statuses. It still reads the
bounded WAL segment into memory. The format bounds the entire
history to one WAL segment: 128 installations including aborts, one
writer, 32 objects, up to 32 inline writes per decision and 512 resident
512-byte pages. Split reservations can refuse writes earlier. There is no
checkpoint rotation, durable page eviction or power-loss qualification.
