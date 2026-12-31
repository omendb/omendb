//! Replacement transaction/storage-kernel primitives.
//!
//! This module is temporary migration scaffolding while the current SeerDB
//! implementation remains the semantic/recovery oracle. The types here are not
//! a second permanent backend; they are the new ownership/concurrency model
//! being qualified before cutover.

mod btree;
mod buffer;
mod commit_append;
mod frame;
mod ids;
mod log;
mod log_io;
mod mvcc;
mod object;
mod ordered_commit;
mod ordered_mvcc;
mod ordered_mvcc_read;
mod ordered_recovery;
mod ordered_txn_read;
mod page_dependency;
mod page_image;
mod page_map;
mod page_store;
mod recovery;
mod resident;
mod runtime_admission;
mod segment_log;
mod store;
mod translation;
mod txn;
mod txn_overlay;
mod undo_store;
mod visibility;
mod write_intent;
mod write_set;

pub use btree::{BTreeError, BTreeLookup, BTreeObject, ObjectMetadata, RangeCursor};
pub use buffer::{
    BufferError, BufferPool, BufferStats, PageGuard, PageIo, PageIoOperation, PageWriteGuard,
};
pub use commit_append::{CommitAppendError, CommitAppender};
pub use frame::{
    FrameMeta, FramePin, FrameState, FrameTransitionError, FrameVersion, FrameWriteLatch,
};
pub use ids::{
    FrameId, FrameIncarnation, FrameRef, PageId, PageKey, StorageObjectId, StoreIncarnation,
};
pub use log::{
    CommitDecision, LogEncodeError, LogParseStatus, LogRecord, LoggedMutation, MutationKind,
    ParsedLogRecord, mutation_digest, parse_log_prefix, parse_log_prefix_frames,
};
pub use log_io::{
    AppendTicket, DurableLog, DurableLogError, LogDevice, LogIoOperation, PrepareLogBatchError,
    PreparedLogBatch,
};
pub use mvcc::{
    InstallIdentity, MvccCodecError, MvccRecord, MvccValue, RecordOwner, RecordVisibility,
    StatusTableError, TransactionStatus, TransactionStatusTable,
};
pub use object::{ObjectAuthority, StorageObjectDescriptor};
pub use ordered_commit::{OrderedCommitCoordinator, OrderedCommitError};
pub use ordered_mvcc::{
    InstallContext, InstallEffectResult, OrderedMvccInstallError, OrderedMvccInstaller,
    PrepareEffectResult, PreparedOrderedMvccEffect,
};
pub use ordered_mvcc_read::{
    MvccLookup, OrderedKeyValueBatch, OrderedMvccRangeCursor, OrderedMvccReadError,
    OrderedMvccReader,
};
pub use ordered_recovery::{OrderedRecoveryApplier, OrderedRecoveryError, RecoveryApplyResult};
pub use ordered_txn_read::OrderedTransactionRangeCursor;
pub use page_dependency::{
    DependencyCheckedPageIo, PageDependencies, PageDependencyError, PageDependencyTable,
    PageMaterialization,
};
pub use page_image::{ImageLocation, PageImageMetadata};
pub use page_map::{PageMap, PageMapEntry, PageMapId, PageMapRef};
pub use page_store::{PageStoreError, PageStoreOperation, PersistentPageIo};
pub use recovery::{RecoveredTransaction, RecoveryAssembler, RecoveryError};
pub use resident::{
    ResidentAccess, ResidentDatabase, ResidentEpochUsage, ResidentError, ResidentLimits,
    ResidentPressure, ResidentRange, ResidentReader, ResidentReaders, ResidentRecheck,
    ResidentRecoveryFloor, ResidentSnapshot, ResidentWait, ResidentWrite, ResidentWriterUsage,
    SharedResidentDatabase,
};
pub use runtime_admission::{
    CheckpointAdmission, CommitAdmission, RuntimeAdmission, RuntimeAdmissionError,
    RuntimeAdmissionState,
};
pub use segment_log::{SegmentedFileLogDevice, SegmentedLogConfig};
pub use store::{StoreComponent, StoreDirectory, StoreError};
pub use translation::{PublishResult, TranslationError, TranslationTable};
pub use txn::{Transaction, TransactionError, TransactionPhase};
pub use txn_overlay::StagedOrderedLookup;
pub use undo_store::{UndoIoOperation, UndoStore, UndoStoreError};
pub use visibility::{VisibilityError, VisibilityFrontier};
pub use write_intent::{WriteIntentError, WriteIntentGuard, WriteIntentTable};
pub use write_set::{FinalEffect, FinalWriteSetError, normalize_final_effects};

// Keep the already-proven logical identity domains instead of manufacturing
// vNext-specific duplicates.
pub use crate::storage::format::{CommitPosition, CommitSeq, Lsn, TxnId, VersionId};
