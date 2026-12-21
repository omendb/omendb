//! OmenDB's transaction and storage kernel.
//!
//! [`TransactionDatabase`] provides snapshot reads and atomic multi-tree writes
//! over the generation-based [`DB`]. SQL semantics and row codecs live in OmenDB.
//! The WAL-first buffered ordered runtime in [`vnext`] does not serve SQL.

#![cfg_attr(test, allow(clippy::disallowed_methods))]

#[cfg(test)]
mod transaction_model;

pub mod allocator;
pub mod blob;
pub mod btree;
pub mod buffer;
pub mod db;
pub mod error;
pub mod mvcc;
pub mod recovery;
pub mod space;
pub mod storage;
pub mod transactional;
pub mod vnext;

// Re-export main types at crate root.
pub use btree::PAGE_SIZE;
pub use db::{
    BatchMutation, BatchTransaction, BatchTransactionState, BlobStorageMode, CheckReport,
    CompactionReport, DB, DBMetrics, DurabilityStatus, HistoryPruneReport, Options,
    PublicationMetrics, PublicationTimingMetrics, ReadView, RepairAction, RepairReport,
    RestoreReport, RetainedSnapshot, Snapshot, SnapshotReport, VacuumProgress, VacuumReport,
    VerificationReport, WalCheckStatus,
};
pub use error::{CheckFailureKind, Error, Result};
pub use storage::StorageMetrics;
pub use storage::format::{
    CommitId, CommitPosition, CommitSeq, GenerationId, HistoryId, Lsn, PageVersion, SnapshotId,
    TreeId, TxnId,
};
pub use transactional::{
    ChangeGcReport, CommittedChange, Cursor, RetentionLease, SnapshotExport, Transaction,
    TransactionDatabase, TransactionState, VersionGcReport,
};
