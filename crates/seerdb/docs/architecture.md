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
