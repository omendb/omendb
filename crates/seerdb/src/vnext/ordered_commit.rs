//! Ordered MVCC commit orchestration.
//!
//! Resident trees install tentative heads before entering the WAL. Spills
//! are never restart inputs. Device-backed trees still require decision and undo
//! durability first: logical WAL cannot reconstruct a tentative physical split.
//! Both paths share intents, owner status, decision order and publication.

use super::{
    BTreeError, BTreeObject, BufferError, BufferPool, CommitAppendError, CommitAppender,
    CommitPosition, CommitSeq, DurableLogError, FinalEffect, FinalWriteSetError, InstallContext,
    MvccCodecError, MvccRecord, MvccValue, OrderedMvccInstallError, OrderedMvccInstaller,
    PageDependencyTable, PageMaterialization, PrepareEffectResult, RuntimeAdmission,
    RuntimeAdmissionError, StatusTableError, StorageObjectId, Transaction, TransactionError,
    TransactionPhase, TransactionStatus, TransactionStatusTable, TxnId, UndoStore, UndoStoreError,
    VersionId, VisibilityError, VisibilityFrontier, WriteIntentError, WriteIntentTable,
};
use std::collections::HashMap;

/// Synchronous write-admission and commit coordinator for ordered objects.
///
/// Coordinators and ordered readers share one mandatory runtime admission
/// authority. Its terminal fence prevents unresolved attempts from returning
/// control to an ordinary reader/writer population when recovery is required.
pub struct OrderedCommitCoordinator<'a> {
    appender: &'a CommitAppender,
    statuses: &'a TransactionStatusTable,
    frontier: &'a VisibilityFrontier,
    intents: &'a WriteIntentTable,
    undo: &'a UndoStore,
    page_dependencies: Option<&'a PageDependencyTable>,
    runtime_admission: &'a RuntimeAdmission,
}

impl<'a> OrderedCommitCoordinator<'a> {
    /// Construct the transient coordinator without page-materialization
    /// dependency attachment.
    #[must_use]
    pub const fn new(
        runtime_admission: &'a RuntimeAdmission,
        appender: &'a CommitAppender,
        statuses: &'a TransactionStatusTable,
        frontier: &'a VisibilityFrontier,
        intents: &'a WriteIntentTable,
        undo: &'a UndoStore,
    ) -> Self {
        Self {
            appender,
            statuses,
            frontier,
            intents,
            undo,
            page_dependencies: None,
            runtime_admission,
        }
    }

    /// Construct a coordinator that attaches exact WAL/undo requirements to
    /// mutated B-tree pages and advances the same table only after successful
    /// durability barriers.
    #[must_use]
    pub fn with_page_dependencies(
        runtime_admission: &'a RuntimeAdmission,
        appender: &'a CommitAppender,
        statuses: &'a TransactionStatusTable,
        frontier: &'a VisibilityFrontier,
        intents: &'a WriteIntentTable,
        undo: &'a UndoStore,
        page_dependencies: &'a PageDependencyTable,
    ) -> Self {
        if let Some(lsn) = appender.durable_lsn() {
            page_dependencies.advance_wal(lsn);
        }
        if let Some(version) = undo.durable_version() {
            page_dependencies.advance_undo(version);
        }
        Self {
            appender,
            statuses,
            frontier,
            intents,
            undo,
            page_dependencies: Some(page_dependencies),
            runtime_admission,
        }
    }

    /// Begin one write transaction at the current contiguous visibility
    /// frontier and register its transaction owner before any current record can
    /// reference it.
    pub fn begin_write(&self, txn_id: TxnId) -> Result<Transaction, OrderedCommitError> {
        self.ensure_open()?;
        self.statuses.begin(txn_id)?;
        Ok(Transaction::new(txn_id, self.frontier.snapshot()))
    }

    /// Cleanly abort a transaction whose commit decision cannot have reached
    /// the WAL. This remains available after the coordinator is fenced so a
    /// caller can discard an active transaction before reopening the runtime.
    pub fn abort(&self, transaction: &mut Transaction) -> Result<(), OrderedCommitError> {
        match transaction.phase() {
            TransactionPhase::Active
            | TransactionPhase::Validating
            | TransactionPhase::Prepared => {}
            actual => return Err(OrderedCommitError::WrongPhase(actual)),
        }
        self.statuses.abort(transaction.id())?;
        if let Err(error) = transaction.abort() {
            self.fence_admission();
            return Err(OrderedCommitError::Transaction(error));
        }
        Ok(())
    }

    /// Commit one transaction across one or more authoritative ordered objects.
    ///
    /// Resident-only pools admit one installer at a time. A clean append
    /// refusal aborts its owner, not the structural edits. Interrupted shared
    /// edits and uncertain decisions fence the runtime. Neither a tentative
    /// head nor a durable decision advances the reader frontier on its own.
    pub fn commit(
        &self,
        transaction: &mut Transaction,
        buffer: &BufferPool,
        trees: &[&BTreeObject],
    ) -> Result<CommitPosition, OrderedCommitError> {
        self.ensure_open()?;
        let _runtime_admission = self.runtime_admission.admit_commit()?;
        if transaction.phase() != TransactionPhase::Active {
            return Err(OrderedCommitError::WrongPhase(transaction.phase()));
        }

        let effects = transaction.final_effects()?;
        let resident = buffer.admit_resident_install(effects.len())?;
        if resident.is_some() {
            // A preceding installer may have fenced after our initial check.
            self.ensure_open()?;
        }
        let PreparedSet {
            intent_guard,
            mut prepared_effects,
            mut max_required_undo,
        } = self.prepare_set(transaction, buffer, trees, &effects, None)?;
        let installer = OrderedMvccInstaller::new(self.statuses, self.undo);
        // Declared after intents and drain membership: unresolved Drop fences
        // and wakes waiters before either of those capabilities is released.
        let mut responsibility = CommitResponsibility {
            coordinator: self,
            transaction,
            resolved: false,
        };
        if resident.is_some() {
            // No tentative page can become restart authority. Leave the
            // owner active while readers follow its complete predecessor.
            self.apply_resident(
                buffer,
                &intent_guard,
                &mut prepared_effects,
                max_required_undo.take(),
            )?;
        }

        let ticket = match self
            .appender
            .append_decision(responsibility.transaction, None)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                if responsibility.transaction.phase() != TransactionPhase::RecoveryRequired {
                    self.cleanup_clean_append_failure(responsibility.transaction)?;
                    responsibility.resolved = true;
                }
                return Err(OrderedCommitError::Append(error));
            }
        };

        self.appender.sync_through(ticket.decision_lsn())?;
        if let Some(dependencies) = self.page_dependencies {
            dependencies.advance_wal(ticket.decision_lsn());
        }
        let position = responsibility
            .transaction
            .mark_durable(ticket.decision_lsn())?;

        self.sync_history(max_required_undo)?;

        for (tree, prepared) in &prepared_effects {
            let installed = if let Some(dependencies) = self.page_dependencies {
                installer.apply_prepared_with_dependencies(
                    tree,
                    buffer,
                    &intent_guard,
                    prepared,
                    PageMaterialization::new(dependencies, ticket.decision_lsn()),
                )
            } else {
                installer.apply_prepared(tree, buffer, &intent_guard, prepared)
            };
            installed?;
        }

        // Readiness publication is not completion: a synchronous commit is only
        // acknowledged once the contiguous frontier covers this CSN, so a
        // snapshot taken after the acknowledgement must observe the effect.
        {
            let _publication = self.runtime_admission.admit_visibility()?;
            self.frontier.publish_commit(
                self.statuses,
                responsibility.transaction.id(),
                ticket.csn(),
            )?;
        }
        // Drain/failure authority must not be locked while waiting for earlier
        // installers. A second short admission establishes ACK versus fencing.
        self.frontier.wait_visible(ticket.csn())?;
        {
            let _completion = self.runtime_admission.admit_visibility()?;
            responsibility.transaction.mark_visible()?;
            responsibility.transaction.release()?;
            responsibility.resolved = true;
        }
        intent_guard.release();
        Ok(position)
    }

    // The resident group holds runtime admission and its own failure fence
    // until all accepted members publish. Retain each intent through that cut.
    pub(super) fn install_resident(
        &self,
        transaction: &mut Transaction,
        buffer: &BufferPool,
        trees: &[&BTreeObject],
        effects: &[FinalEffect],
        cuts: &[CommitSeq],
    ) -> Result<super::WriteIntentGuard<'a>, OrderedCommitError> {
        self.ensure_open()?;
        let _installer = buffer
            .admit_resident_install(effects.len())?
            .expect("resident group requires a resident pool");
        let mut set = self.prepare_set(transaction, buffer, trees, effects, Some(cuts))?;
        self.apply_resident(
            buffer,
            &set.intent_guard,
            &mut set.prepared_effects,
            set.max_required_undo,
        )?;
        Ok(set.intent_guard)
    }

    fn apply_resident(
        &self,
        buffer: &BufferPool,
        intent_guard: &super::WriteIntentGuard<'_>,
        prepared: &mut Vec<PreparedEntry<'_>>,
        required: Option<VersionId>,
    ) -> Result<(), OrderedCommitError> {
        self.sync_history(required)?;
        let installer = OrderedMvccInstaller::new(self.statuses, self.undo);
        for (tree, effect) in prepared.drain(..) {
            installer.apply_prepared(tree, buffer, intent_guard, &effect)?;
        }
        Ok(())
    }

    fn prepare_set<'tree>(
        &self,
        transaction: &mut Transaction,
        buffer: &BufferPool,
        trees: &[&'tree BTreeObject],
        effects: &[FinalEffect],
        resident_cuts: Option<&[CommitSeq]>,
    ) -> Result<PreparedSet<'a, 'tree>, OrderedCommitError> {
        let intent_guard = self.intents.try_acquire(transaction.id(), effects)?;
        // Only the resident group preflights sizes during private preparation
        // and supplies a complete set of leased cuts. Other callers must
        // preserve every predecessor for unregistered historical readers.
        let objects = self.preflight(buffer, trees, effects, resident_cuts.is_some())?;
        self.require_active_status(transaction.id())?;

        let mut installer = OrderedMvccInstaller::new(self.statuses, self.undo);
        if let Some(cuts) = resident_cuts {
            installer = installer.with_resident_cuts(cuts);
        }
        let mut prepared_effects = Vec::with_capacity(effects.len());
        let mut max_required_undo = None;
        for effect in effects {
            let tree = objects
                .get(&effect.object())
                .copied()
                .ok_or(OrderedCommitError::MissingObject(effect.object()))?;
            let prepared = match installer.prepare(
                tree,
                buffer,
                &intent_guard,
                effect,
                InstallContext::Live {
                    snapshot: transaction.snapshot(),
                },
            ) {
                Ok(prepared) => prepared,
                Err(error) => {
                    if prepare_failure_requires_fence(&error) {
                        self.fence_admission();
                    }
                    return Err(OrderedCommitError::Install(error));
                }
            };
            if let Some(version) = prepared.required_undo() {
                max_required_undo = Some(max_version(max_required_undo, version));
            }
            if let PrepareEffectResult::Prepared(prepared) = prepared {
                prepared_effects.push((tree, prepared));
            }
        }

        transaction.begin_validation()?;
        Ok(PreparedSet {
            intent_guard,
            prepared_effects,
            max_required_undo,
        })
    }

    /// Whether an unresolved runtime failure has stopped further write
    /// admission until recovery/reopen.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.runtime_admission.ensure_read_admission().is_err()
    }

    fn sync_history(&self, required: Option<VersionId>) -> Result<(), OrderedCommitError> {
        if let Some(version) = required {
            let durable = self.undo.sync_through(version)?;
            if let Some(dependencies) = self.page_dependencies {
                dependencies.advance_undo(durable);
            }
        }
        Ok(())
    }

    fn preflight<'b>(
        &self,
        buffer: &BufferPool,
        trees: &[&'b BTreeObject],
        effects: &[FinalEffect],
        sizes_checked: bool,
    ) -> Result<HashMap<StorageObjectId, &'b BTreeObject>, OrderedCommitError> {
        let mut objects = HashMap::with_capacity(trees.len());
        for tree in trees {
            let descriptor = tree.descriptor();
            if !descriptor.authority().requires_commit_recovery() {
                return Err(OrderedCommitError::DerivedObject(descriptor.id()));
            }
            if objects.insert(descriptor.id(), *tree).is_some() {
                return Err(OrderedCommitError::DuplicateObject(descriptor.id()));
            }
        }

        for effect in effects {
            let tree = objects
                .get(&effect.object())
                .copied()
                .ok_or(OrderedCommitError::MissingObject(effect.object()))?;
            if sizes_checked {
                continue;
            }
            let value = match effect.kind() {
                super::MutationKind::OrderedPut => MvccValue::Inline(effect.value().to_vec()),
                super::MutationKind::OrderedDelete => MvccValue::Tombstone,
            };
            let encoded =
                MvccRecord::installed(effect.txn_id(), effect.ordinal(), None, value).to_bytes()?;
            tree.preflight_inline_upsert(buffer, effect.key(), &encoded)?;
        }
        Ok(objects)
    }

    fn require_active_status(&self, txn: TxnId) -> Result<(), OrderedCommitError> {
        let actual = self.statuses.status(txn)?;
        if actual == Some(TransactionStatus::Active) {
            Ok(())
        } else {
            Err(OrderedCommitError::WriterStatus { txn, actual })
        }
    }

    fn cleanup_clean_append_failure(
        &self,
        transaction: &mut Transaction,
    ) -> Result<(), OrderedCommitError> {
        self.statuses.abort(transaction.id())?;
        if transaction.phase() != TransactionPhase::Aborted {
            transaction.abort()?;
        }
        Ok(())
    }

    /// Establish the unresolved-failure fence.
    ///
    /// Every post-decision failure path routes through here so completion
    /// waiters are woken with recovery-required semantics instead of blocking on
    /// a frontier that cannot advance until recovery.
    fn fence_unresolved(&self, transaction: &mut Transaction) {
        self.fence_admission();
        if transaction.phase() != TransactionPhase::RecoveryRequired {
            let _ = transaction.mark_recovery_required();
        }
    }

    fn fence_admission(&self) {
        self.runtime_admission.require_recovery();
        self.frontier.require_recovery();
    }

    fn ensure_open(&self) -> Result<(), OrderedCommitError> {
        if self.is_fenced() {
            return Err(OrderedCommitError::Fenced);
        }
        self.runtime_admission.ensure_read_admission()?;
        Ok(())
    }
}

type PreparedEntry<'tree> = (&'tree BTreeObject, Box<super::PreparedOrderedMvccEffect>);
struct PreparedSet<'runtime, 'tree> {
    intent_guard: super::WriteIntentGuard<'runtime>,
    prepared_effects: Vec<PreparedEntry<'tree>>,
    max_required_undo: Option<VersionId>,
}

/// Owns an attempt even when append panics before returning a ticket. Returned
/// errors and unwinds have the same terminal fence; only a proven clean refusal
/// or completed visible transaction disarms it.
struct CommitResponsibility<'c, 'runtime> {
    coordinator: &'c OrderedCommitCoordinator<'runtime>,
    transaction: &'c mut Transaction,
    resolved: bool,
}

impl Drop for CommitResponsibility<'_, '_> {
    fn drop(&mut self) {
        if !self.resolved {
            self.coordinator.fence_unresolved(self.transaction);
        }
    }
}

fn max_version(current: Option<VersionId>, candidate: VersionId) -> VersionId {
    match current {
        Some(current) if current >= candidate => current,
        _ => candidate,
    }
}

fn prepare_failure_requires_fence(error: &OrderedMvccInstallError) -> bool {
    !matches!(
        error,
        OrderedMvccInstallError::SnapshotConflict { .. }
            | OrderedMvccInstallError::ActiveWriterConflict(_)
            | OrderedMvccInstallError::BTree(BTreeError::Buffer(BufferError::NoVictim))
    )
}

#[derive(Debug, thiserror::Error)]
pub enum OrderedCommitError {
    #[error("ordered commit coordinator is fenced until recovery/reopen")]
    Fenced,
    #[error("ordered commit requires an active transaction, found {0:?}")]
    WrongPhase(TransactionPhase),
    #[error("ordered commit object set contains duplicate object {0:?}")]
    DuplicateObject(StorageObjectId),
    #[error("ordered commit is missing authoritative object {0:?}")]
    MissingObject(StorageObjectId),
    #[error("derived object {0:?} cannot participate in authoritative ordered commit")]
    DerivedObject(StorageObjectId),
    #[error("transaction {txn:?} has invalid commit-coordinator status {actual:?}")]
    WriterStatus {
        txn: TxnId,
        actual: Option<TransactionStatus>,
    },
    #[error(transparent)]
    Admission(#[from] RuntimeAdmissionError),
    #[error(transparent)]
    WriteSet(#[from] FinalWriteSetError),
    #[error(transparent)]
    Intent(#[from] WriteIntentError),
    #[error(transparent)]
    Buffer(#[from] BufferError),
    #[error(transparent)]
    BTree(#[from] BTreeError),
    #[error(transparent)]
    Codec(#[from] MvccCodecError),
    #[error(transparent)]
    Status(#[from] StatusTableError),
    #[error(transparent)]
    Append(#[from] CommitAppendError),
    #[error(transparent)]
    Log(#[from] DurableLogError),
    #[error(transparent)]
    Transaction(#[from] TransactionError),
    #[error(transparent)]
    Install(#[from] OrderedMvccInstallError),
    #[error(transparent)]
    Undo(#[from] UndoStoreError),
    #[error(transparent)]
    Visibility(#[from] VisibilityError),
}

#[cfg(test)]
#[path = "ordered_commit_failure_tests.rs"]
mod failure_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vnext::{
        BTreeLookup, CommitSeq, DependencyCheckedPageIo, DurableLog, LogDevice, LogIoOperation,
        ObjectAuthority, OrderedMvccReader, PageId, PageIo, PageKey, RecordOwner,
        RuntimeAdmissionState, StorageObjectDescriptor, StoreDirectory,
    };
    use durable_fs::SyncClass;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError};
    use std::sync::{Arc, Condvar, Mutex, RwLock};
    use std::time::{Duration, Instant};

    #[derive(Default)]
    struct MemoryPageIo {
        pages: RwLock<HashMap<PageKey, Vec<u8>>>,
    }

    impl PageIo for MemoryPageIo {
        fn read_page(&self, key: PageKey, destination: &mut [u8]) -> io::Result<()> {
            let pages = self
                .pages
                .read()
                .map_err(|_| io::Error::other("page map poisoned"))?;
            let page = pages
                .get(&key)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing page"))?;
            destination.copy_from_slice(page);
            Ok(())
        }

        fn write_page(&self, key: PageKey, source: &[u8]) -> io::Result<()> {
            self.pages
                .write()
                .map_err(|_| io::Error::other("page map poisoned"))?
                .insert(key, source.to_vec());
            Ok(())
        }
    }

    #[derive(Default)]
    struct MemoryLogDevice {
        bytes: Mutex<Vec<u8>>,
        fail_sync: AtomicBool,
    }

    impl MemoryLogDevice {
        fn bytes(&self) -> Vec<u8> {
            self.bytes.lock().expect("log lock").clone()
        }

        fn fail_next_sync(&self) {
            self.fail_sync.store(true, Ordering::Release);
        }
    }

    impl LogDevice for MemoryLogDevice {
        fn append(&self, bytes: &[u8]) -> io::Result<super::super::Lsn> {
            let mut log = self
                .bytes
                .lock()
                .map_err(|_| io::Error::other("log poisoned"))?;
            log.extend_from_slice(bytes);
            super::super::Lsn::from_wal_position(0, log.len() as u64)
                .ok_or_else(|| io::Error::other("log LSN overflow"))
        }

        fn sync_through(&self, _lsn: super::super::Lsn) -> io::Result<()> {
            if self.fail_sync.swap(false, Ordering::AcqRel) {
                Err(io::Error::other("injected WAL sync failure"))
            } else {
                Ok(())
            }
        }
    }

    #[derive(Default)]
    struct BlockingSyncLogDevice {
        bytes: Mutex<Vec<u8>>,
        entered: Mutex<bool>,
        entered_cv: Condvar,
        release: Mutex<bool>,
        release_cv: Condvar,
    }

    impl BlockingSyncLogDevice {
        fn wait_until_sync(&self) {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut entered = self.entered.lock().expect("entered lock");
            while !*entered {
                let now = Instant::now();
                assert!(now < deadline, "commit never reached WAL sync");
                let (next, timeout) = self
                    .entered_cv
                    .wait_timeout(entered, deadline - now)
                    .expect("entered wait");
                entered = next;
                assert!(
                    !timeout.timed_out() || *entered,
                    "commit never reached WAL sync"
                );
            }
        }

        fn release_sync(&self) {
            let mut release = self.release.lock().expect("release lock");
            *release = true;
            drop(release);
            self.release_cv.notify_all();
        }
    }

    impl LogDevice for BlockingSyncLogDevice {
        fn append(&self, bytes: &[u8]) -> io::Result<super::super::Lsn> {
            let mut log = self
                .bytes
                .lock()
                .map_err(|_| io::Error::other("log poisoned"))?;
            log.extend_from_slice(bytes);
            super::super::Lsn::from_wal_position(0, log.len() as u64)
                .ok_or_else(|| io::Error::other("log LSN overflow"))
        }

        fn sync_through(&self, _lsn: super::super::Lsn) -> io::Result<()> {
            let mut entered = self
                .entered
                .lock()
                .map_err(|_| io::Error::other("entered lock poisoned"))?;
            *entered = true;
            drop(entered);
            self.entered_cv.notify_all();

            let mut release = self
                .release
                .lock()
                .map_err(|_| io::Error::other("release lock poisoned"))?;
            while !*release {
                release = self
                    .release_cv
                    .wait(release)
                    .map_err(|_| io::Error::other("release wait poisoned"))?;
            }
            Ok(())
        }
    }

    fn descriptor(id: u64) -> StorageObjectDescriptor {
        StorageObjectDescriptor::new(StorageObjectId::new(id), ObjectAuthority::Authoritative)
    }

    #[test]
    fn multi_object_commit_publishes_only_after_install_and_preserves_old_snapshot() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(16, 512, page_device).expect("buffer");
        let rows = BTreeObject::create(descriptor(1), &buffer).expect("rows");
        let index = BTreeObject::create(descriptor(2), &buffer).expect("index");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );

        let mut first = coordinator
            .begin_write(TxnId::new(1))
            .expect("first begins");
        first
            .stage_ordered_put(descriptor(1), b"row".to_vec(), b"row-v1".to_vec())
            .expect("row stages");
        first
            .stage_ordered_put(descriptor(2), b"idx".to_vec(), b"idx-v1".to_vec())
            .expect("index stages");
        let first_position = coordinator
            .commit(&mut first, &buffer, &[&rows, &index])
            .expect("first commits");
        assert_eq!(first.phase(), TransactionPhase::Released);
        assert_eq!(frontier.snapshot(), first_position.csn);
        assert_eq!(appender.durable_lsn(), Some(first_position.lsn));

        let old_snapshot = frontier.snapshot();
        let mut second = coordinator
            .begin_write(TxnId::new(2))
            .expect("second begins");
        second
            .stage_ordered_put(descriptor(1), b"row".to_vec(), b"row-v2".to_vec())
            .expect("row update stages");
        second
            .stage_ordered_put(descriptor(2), b"idx".to_vec(), b"idx-v2".to_vec())
            .expect("index update stages");
        let second_position = coordinator
            .commit(&mut second, &buffer, &[&rows, &index])
            .expect("second commits");
        assert_eq!(second_position.csn.get(), first_position.csn.get() + 1);
        assert!(
            undo.durable_version()
                .is_some_and(|version| version.get() >= 2)
        );

        let reader = OrderedMvccReader::new(&admission, &statuses, &undo);
        assert_eq!(
            reader
                .lookup(&rows, &buffer, b"row", None, old_snapshot)
                .expect("old row"),
            super::super::MvccLookup::Found(b"row-v1".to_vec())
        );
        assert_eq!(
            reader
                .lookup(&index, &buffer, b"idx", None, old_snapshot)
                .expect("old index"),
            super::super::MvccLookup::Found(b"idx-v1".to_vec())
        );
        assert_eq!(
            reader
                .lookup(&rows, &buffer, b"row", None, frontier.snapshot())
                .expect("new row"),
            super::super::MvccLookup::Found(b"row-v2".to_vec())
        );
        assert_eq!(
            reader
                .lookup(&index, &buffer, b"idx", None, frontier.snapshot())
                .expect("new index"),
            super::super::MvccLookup::Found(b"idx-v2".to_vec())
        );
    }

    #[test]
    fn resident_admission_refuses_frame_and_split_overflow_before_install() {
        let buffer = BufferPool::resident(16, 512).unwrap();
        let tree = BTreeObject::create(descriptor(1), &buffer).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let store = StoreDirectory::create(directory.path()).unwrap();
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).unwrap();
        let device = Arc::new(MemoryLogDevice::default());
        let appender =
            CommitAppender::new(Arc::new(DurableLog::new(device.clone())), CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );

        // Each entry fits an empty page. Three effects exceed the worst-case
        // split grant; a 59-byte payload plus envelope, key, tag and slot is
        // one byte over the resident split limit for this page size.
        for (id, count, bytes) in [(1, 3, 1), (2, 1, 59)] {
            let mut tx = coordinator.begin_write(TxnId::new(id)).unwrap();
            for key in 0u8..count {
                tx.stage_ordered_put(descriptor(1), vec![key], vec![0; bytes])
                    .unwrap();
            }
            let error = coordinator.commit(&mut tx, &buffer, &[&tree]).unwrap_err();
            match id {
                1 => assert!(matches!(
                    error,
                    OrderedCommitError::Buffer(BufferError::NoVictim)
                )),
                _ => assert!(matches!(
                    error,
                    OrderedCommitError::BTree(BTreeError::EntryTooLarge)
                )),
            }
            assert_eq!(tx.phase(), TransactionPhase::Active);
            assert_eq!(tree.lookup(&buffer, &[0]).unwrap(), BTreeLookup::NotFound);
            assert!(device.bytes().is_empty());
            coordinator.abort(&mut tx).unwrap();
        }
        let mut tx = coordinator.begin_write(TxnId::new(3)).unwrap();
        tx.stage_ordered_put(descriptor(1), vec![0], vec![0; 58])
            .unwrap();
        coordinator.commit(&mut tx, &buffer, &[&tree]).unwrap();
        assert_eq!(frontier.snapshot(), CommitSeq::new(1));
    }

    #[test]
    fn resident_updates_are_installed_before_sync_and_publish_together() {
        let buffer = BufferPool::resident(64, 512).unwrap();
        let rows = BTreeObject::create(descriptor(1), &buffer).unwrap();
        let index = BTreeObject::create(descriptor(2), &buffer).unwrap();
        let trees = [&rows, &index];
        let directory = tempfile::tempdir().unwrap();
        let store = StoreDirectory::create(directory.path()).unwrap();
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).unwrap();
        let device = Arc::new(BlockingSyncLogDevice::default());
        let log = Arc::new(DurableLog::new(device.clone()));
        let appender = CommitAppender::new(log, CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let reader = OrderedMvccReader::new(&admission, &statuses, &undo);
        let stage = |id, value: &[u8]| {
            let mut tx = coordinator.begin_write(TxnId::new(id)).unwrap();
            for tree in trees {
                tx.stage_ordered_put(tree.descriptor(), b"k".to_vec(), value.to_vec())
                    .unwrap();
            }
            tx
        };
        let check = |snapshot, expected: &[u8]| {
            for tree in trees {
                assert_eq!(
                    reader.lookup(tree, &buffer, b"k", None, snapshot).unwrap(),
                    crate::vnext::MvccLookup::Found(expected.to_vec())
                );
                let mut scan = reader.range_cursor(tree, b"a", b"z", None, snapshot);
                assert_eq!(
                    scan.next_batch(&reader, tree, &buffer, 2).unwrap(),
                    vec![(b"k".to_vec(), expected.to_vec())]
                );
            }
        };
        device.release_sync();
        let old = coordinator
            .commit(&mut stage(1, b"old"), &buffer, &trees)
            .unwrap();
        *device.entered.lock().unwrap() = false;
        *device.release.lock().unwrap() = false;
        let mut update = stage(2, b"new");
        std::thread::scope(|scope| {
            let commit = scope.spawn(|| coordinator.commit(&mut update, &buffer, &trees));
            device.wait_until_sync();
            // Hold the publication gate while the WAL barrier completes.
            let publication = admission.admit_visibility().unwrap();
            device.release_sync();
            let deadline = Instant::now() + Duration::from_secs(10);
            while appender.durable_lsn() == Some(old.lsn) {
                assert!(Instant::now() < deadline, "WAL barrier did not finish");
                std::thread::yield_now();
            }
            assert_eq!(frontier.snapshot(), old.csn);
            assert_eq!(
                statuses.status(TxnId::new(2)).unwrap(),
                Some(TransactionStatus::Active)
            );
            for tree in trees {
                let BTreeLookup::Found(bytes) = tree.lookup(&buffer, b"k").unwrap() else {
                    panic!("missing physical head");
                };
                let head = MvccRecord::from_bytes(&bytes).unwrap();
                assert_eq!(head.owner(), RecordOwner::Transaction(TxnId::new(2)));
                assert_eq!(head.value(), &MvccValue::Inline(b"new".to_vec()));
                assert!(head.undo_head().is_some());
                assert!(matches!(
                    buffer.flush_page(PageKey::new(tree.descriptor().id(), tree.root())),
                    Err(BufferError::NoBackingDevice)
                ));
            }
            check(frontier.snapshot(), b"old");
            drop(publication);
            let position = commit.join().unwrap().unwrap();
            assert_eq!(position.csn, CommitSeq::new(2));
        });
        check(old.csn, b"old");
        check(frontier.snapshot(), b"new");
    }

    #[test]
    fn dependency_aware_commit_advances_both_materialization_frontiers() {
        let physical = Arc::new(MemoryPageIo::default());
        let page_dependencies = Arc::new(PageDependencyTable::new());
        let checked = Arc::new(DependencyCheckedPageIo::new(
            physical,
            Arc::clone(&page_dependencies),
        ));
        let buffer = BufferPool::new(8, 512, checked).expect("buffer");
        let tree = BTreeObject::create(descriptor(9), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::with_page_dependencies(
            &admission,
            &appender,
            &statuses,
            &frontier,
            &intents,
            &undo,
            page_dependencies.as_ref(),
        );

        let mut first = coordinator
            .begin_write(TxnId::new(90))
            .expect("first begins");
        first
            .stage_ordered_put(descriptor(9), b"key".to_vec(), b"v1".to_vec())
            .expect("first stages");
        coordinator
            .commit(&mut first, &buffer, &[&tree])
            .expect("first commits");

        let mut second = coordinator
            .begin_write(TxnId::new(91))
            .expect("second begins");
        second
            .stage_ordered_put(descriptor(9), b"key".to_vec(), b"v2".to_vec())
            .expect("second stages");
        let position = coordinator
            .commit(&mut second, &buffer, &[&tree])
            .expect("second commits");

        let page = PageKey::new(tree.descriptor().id(), PageId::new(0));
        let required = page_dependencies
            .requirements(page)
            .expect("requirements read");
        assert_eq!(required.required_wal(), position.lsn);
        assert_eq!(required.required_undo(), Some(VersionId::new(1)));
        assert_eq!(page_dependencies.durable_wal(), position.lsn);
        assert_eq!(page_dependencies.durable_undo(), Some(VersionId::new(1)));
        assert!(page_dependencies.is_eligible(page).expect("page eligible"));
        buffer.flush_page(page).expect("eligible page flushes");
    }

    #[test]
    fn checkpoint_drain_waits_for_real_commit_through_visibility_completion() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(13), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(BlockingSyncLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let mut transaction = coordinator
            .begin_write(TxnId::new(130))
            .expect("transaction begins");
        transaction
            .stage_ordered_put(descriptor(13), b"key".to_vec(), b"value".to_vec())
            .expect("stages");

        let (commit_tx, commit_rx) = mpsc::channel();
        let (checkpoint_tx, checkpoint_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                commit_tx
                    .send(coordinator.commit(&mut transaction, &buffer, &[&tree]))
                    .expect("send commit result");
            });

            log_device.wait_until_sync();
            assert_eq!(admission.active_commits().expect("count"), 1);

            scope.spawn(|| {
                let result = admission.begin_checkpoint();
                match result {
                    Ok(checkpoint) => {
                        checkpoint_tx.send(Ok(())).expect("send checkpoint result");
                        drop(checkpoint);
                    }
                    Err(error) => {
                        checkpoint_tx
                            .send(Err(error))
                            .expect("send checkpoint error");
                    }
                }
            });

            let deadline = Instant::now() + Duration::from_secs(10);
            while admission.state().expect("state") != RuntimeAdmissionState::Checkpointing {
                assert!(
                    Instant::now() < deadline,
                    "checkpoint never entered drain state"
                );
                std::thread::yield_now();
            }
            assert!(
                matches!(checkpoint_rx.try_recv(), Err(TryRecvError::Empty)),
                "checkpoint completed while an admitted commit was still blocked in WAL sync"
            );

            log_device.release_sync();
            let position = commit_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("commit returns")
                .expect("commit succeeds");
            assert_eq!(position.csn, CommitSeq::new(1));
            checkpoint_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("checkpoint drain completes")
                .expect("checkpoint succeeds");
        });

        assert_eq!(frontier.snapshot(), CommitSeq::new(1));
        assert_eq!(admission.active_commits().expect("count"), 0);
        assert_eq!(
            admission.state().expect("state"),
            RuntimeAdmissionState::Open
        );
    }

    #[test]
    fn checkpoint_drain_refuses_new_commit_before_wal_and_reopens_cleanly() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(14), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );

        let mut transaction = coordinator
            .begin_write(TxnId::new(140))
            .expect("transaction begins");
        transaction
            .stage_ordered_put(descriptor(14), b"key".to_vec(), b"value".to_vec())
            .expect("stages");

        let checkpoint = admission.begin_checkpoint().expect("checkpoint starts");
        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::Admission(
                RuntimeAdmissionError::CheckpointInProgress
            ))
        ));
        assert_eq!(transaction.phase(), TransactionPhase::Active);
        assert!(log_device.bytes().is_empty());
        drop(checkpoint);

        coordinator
            .commit(&mut transaction, &buffer, &[&tree])
            .expect("commit proceeds after checkpoint interval");
        assert_eq!(admission.active_commits().expect("count"), 0);
    }

    #[test]
    fn snapshot_conflict_is_rejected_before_wal_decision() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(12), &buffer).expect("tree");
        let newer = MvccRecord::new(
            RecordOwner::Frozen(super::super::CommitSeq::new(2)),
            None,
            MvccValue::Inline(b"newer".to_vec()),
        );
        tree.insert(&buffer, b"key", &newer.to_bytes().expect("encode"))
            .expect("seed newer predecessor");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let mut transaction = coordinator
            .begin_write(TxnId::new(120))
            .expect("transaction begins at snapshot zero");
        transaction
            .stage_ordered_put(descriptor(12), b"key".to_vec(), b"mine".to_vec())
            .expect("stages");

        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::Install(
                OrderedMvccInstallError::SnapshotConflict { .. }
            ))
        ));
        assert_eq!(transaction.phase(), TransactionPhase::Active);
        assert!(log_device.bytes().is_empty());
        assert!(!coordinator.is_fenced());
        assert_eq!(
            tree.lookup(&buffer, b"key").expect("lookup"),
            BTreeLookup::Found(newer.to_bytes().expect("encode"))
        );
        // An aborted overwrite hides the same committed predecessor physically,
        // but must not allow this stale transaction to overwrite it.
        let loser = TxnId::new(121);
        statuses.begin(loser).expect("begin loser");
        let version = undo.append(&newer).expect("retain predecessor");
        let head = MvccRecord::installed(loser, 0, Some(version), MvccValue::Tombstone)
            .to_bytes()
            .expect("encode aborted delete");
        tree.upsert(&buffer, b"key", &head).expect("install delete");
        statuses.abort(loser).expect("abort delete");
        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::Install(
                OrderedMvccInstallError::SnapshotConflict { predecessor, snapshot }
            )) if predecessor.get() == 2 && snapshot.get() == 0
        ));
        assert!(log_device.bytes().is_empty());
        assert!(!coordinator.is_fenced());
        assert_eq!(
            tree.lookup(&buffer, b"key").unwrap(),
            BTreeLookup::Found(head)
        );
        coordinator
            .abort(&mut transaction)
            .expect("conflict aborts cleanly");
    }

    #[test]
    fn corrupt_current_is_rejected_before_wal_and_fences_runtime() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(1), &buffer).expect("tree");
        tree.insert(&buffer, b"key", b"not-an-mvcc-record")
            .expect("corrupt logical seed");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let mut transaction = coordinator
            .begin_write(TxnId::new(30))
            .expect("transaction begins");
        transaction
            .stage_ordered_put(descriptor(1), b"key".to_vec(), b"value".to_vec())
            .expect("stages");

        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::Install(OrderedMvccInstallError::Codec(
                _
            )))
        ));
        assert!(coordinator.is_fenced());
        assert_eq!(transaction.phase(), TransactionPhase::Active);
        assert!(log_device.bytes().is_empty());
        assert_eq!(frontier.snapshot(), super::super::CommitSeq::new(0));
        coordinator
            .abort(&mut transaction)
            .expect("active transaction aborts");
        assert!(matches!(
            coordinator.begin_write(TxnId::new(31)),
            Err(OrderedCommitError::Fenced)
        ));
    }

    #[test]
    fn oversized_value_is_refused_before_wal_and_remains_retryable() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(4, 384, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(1), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let mut transaction = coordinator
            .begin_write(TxnId::new(10))
            .expect("transaction begins");
        transaction
            .stage_ordered_put(descriptor(1), b"key".to_vec(), vec![0; 512])
            .expect("stages");

        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::BTree(BTreeError::EntryTooLarge))
        ));
        assert_eq!(transaction.phase(), TransactionPhase::Active);
        assert!(log_device.bytes().is_empty());
        assert!(!coordinator.is_fenced());
        coordinator.abort(&mut transaction).expect("clean abort");
    }

    #[test]
    fn wal_sync_failure_fences_before_installation() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(1), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device.clone()));
        let appender = CommitAppender::new(log, super::super::CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );
        let mut transaction = coordinator
            .begin_write(TxnId::new(20))
            .expect("transaction begins");
        transaction
            .stage_ordered_put(descriptor(1), b"key".to_vec(), b"value".to_vec())
            .expect("stages");
        log_device.fail_next_sync();

        assert!(matches!(
            coordinator.commit(&mut transaction, &buffer, &[&tree]),
            Err(OrderedCommitError::Log(DurableLogError::Io {
                operation: LogIoOperation::Sync,
                ..
            }))
        ));
        assert!(coordinator.is_fenced());
        assert_eq!(transaction.phase(), TransactionPhase::RecoveryRequired);
        assert_eq!(frontier.snapshot(), super::super::CommitSeq::new(0));
        assert_eq!(
            tree.lookup(&buffer, b"key").expect("lookup"),
            BTreeLookup::NotFound
        );
    }

    /// Block until `txn` has published `csn` as committed, or give up.
    ///
    /// Readiness publication happens inside completion, so observing it is how a
    /// test waits for the exact state where a frontier gap can withhold
    /// acknowledgement.
    fn wait_until_committed(statuses: &TransactionStatusTable, txn: TxnId, csn: CommitSeq) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if statuses.status(txn).expect("status") == Some(TransactionStatus::Committed(csn)) {
                return true;
            }
            std::thread::yield_now();
        }
        false
    }

    /// A later commit must not be acknowledged while an earlier admitted CSN is
    /// published ready but not visible; closing the gap completes it.
    #[test]
    fn later_commit_waits_for_the_earlier_csn_visibility_gap_to_close() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(1), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device));
        let appender = CommitAppender::new(log, CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );

        let mut first = coordinator
            .begin_write(TxnId::new(31))
            .expect("first begins");
        first
            .stage_ordered_put(descriptor(1), b"a".to_vec(), b"a-v1".to_vec())
            .expect("stages");
        let first_position = coordinator
            .commit(&mut first, &buffer, &[&tree])
            .expect("first commits");
        assert_eq!(first_position.csn, CommitSeq::new(1));
        assert_eq!(frontier.snapshot(), CommitSeq::new(1));

        // An admitted writer that appended CSN 2 and then stalled before
        // readiness publication. Its intents stay retained, as in the runtime.
        let mut stalled = coordinator
            .begin_write(TxnId::new(32))
            .expect("stalled begins");
        stalled
            .stage_ordered_put(descriptor(1), b"b".to_vec(), b"b-v1".to_vec())
            .expect("stages");
        let stalled_effects = stalled.final_effects().expect("canonical effects");
        let stalled_intents = intents
            .try_acquire(stalled.id(), &stalled_effects)
            .expect("stalled intents");
        stalled.begin_validation().expect("stalled validates");
        assert_eq!(
            appender
                .append_validated(&mut stalled)
                .expect("stalled appends")
                .csn(),
            CommitSeq::new(2)
        );

        let mut later = coordinator
            .begin_write(TxnId::new(33))
            .expect("later begins");
        later
            .stage_ordered_put(descriptor(1), b"c".to_vec(), b"c-v1".to_vec())
            .expect("stages");
        let later_id = later.id();

        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                started_tx.send(()).expect("signal start");
                let result = coordinator.commit(&mut later, &buffer, &[&tree]);
                result_tx.send(result).expect("send result");
            });
            started_rx.recv().expect("commit starts");

            assert!(
                wait_until_committed(&statuses, later_id, CommitSeq::new(3)),
                "later commit never published readiness"
            );
            assert_eq!(
                frontier.snapshot(),
                CommitSeq::new(1),
                "readiness must not advance the visible frontier across the gap"
            );
            assert!(
                matches!(result_rx.try_recv(), Err(TryRecvError::Empty)),
                "later commit was acknowledged before its CSN was visible"
            );

            frontier
                .publish_commit(&statuses, stalled.id(), CommitSeq::new(2))
                .expect("stalled publishes");
            let position = result_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("later commit returns once the gap closes")
                .expect("later commit succeeds");
            assert_eq!(position.csn, CommitSeq::new(3));
            assert_eq!(frontier.snapshot(), CommitSeq::new(3));
        });

        drop(stalled_intents);
        let reader = OrderedMvccReader::new(&admission, &statuses, &undo);
        assert_eq!(
            reader
                .lookup(&tree, &buffer, b"c", None, frontier.snapshot())
                .expect("later row"),
            super::super::MvccLookup::Found(b"c-v1".to_vec())
        );
    }

    /// An unresolved earlier durable decision must wake waiting commits with a
    /// recovery-required outcome instead of acknowledging them or blocking
    /// forever.
    #[test]
    fn unresolved_earlier_decision_fails_waiting_commit_with_recovery_required() {
        let page_device = Arc::new(MemoryPageIo::default());
        let buffer = BufferPool::new(8, 512, page_device).expect("buffer");
        let tree = BTreeObject::create(descriptor(1), &buffer).expect("tree");
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("undo");
        let log_device = Arc::new(MemoryLogDevice::default());
        let log = Arc::new(DurableLog::new(log_device));
        let appender = CommitAppender::new(log, CommitSeq::new(0));
        let statuses = TransactionStatusTable::new();
        let frontier = VisibilityFrontier::default();
        let intents = WriteIntentTable::new();
        let admission = RuntimeAdmission::new();
        let coordinator = OrderedCommitCoordinator::new(
            &admission, &appender, &statuses, &frontier, &intents, &undo,
        );

        let mut first = coordinator
            .begin_write(TxnId::new(41))
            .expect("first begins");
        first
            .stage_ordered_put(descriptor(1), b"a".to_vec(), b"a-v1".to_vec())
            .expect("stages");
        coordinator
            .commit(&mut first, &buffer, &[&tree])
            .expect("first commits");

        let mut stalled = coordinator
            .begin_write(TxnId::new(42))
            .expect("stalled begins");
        stalled
            .stage_ordered_put(descriptor(1), b"b".to_vec(), b"b-v1".to_vec())
            .expect("stages");
        stalled.begin_validation().expect("stalled validates");
        appender
            .append_validated(&mut stalled)
            .expect("stalled appends");

        let mut later = coordinator
            .begin_write(TxnId::new(43))
            .expect("later begins");
        later
            .stage_ordered_put(descriptor(1), b"c".to_vec(), b"c-v1".to_vec())
            .expect("stages");
        let later_id = later.id();

        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                started_tx.send(()).expect("signal start");
                let result = coordinator.commit(&mut later, &buffer, &[&tree]);
                result_tx.send(result).expect("send result");
            });
            started_rx.recv().expect("commit starts");
            assert!(
                wait_until_committed(&statuses, later_id, CommitSeq::new(3)),
                "later commit never published readiness"
            );
            assert!(
                matches!(
                    result_rx.recv_timeout(Duration::from_millis(500)),
                    Err(RecvTimeoutError::Timeout)
                ),
                "later commit must not be acknowledged while CSN 2 is unpublished"
            );

            // The stalled transaction fails after its durable decision existed.
            coordinator.fence_unresolved(&mut stalled);
            let result = result_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("waiting commit wakes");
            assert!(
                matches!(
                    result,
                    Err(OrderedCommitError::Visibility(
                        VisibilityError::RecoveryRequired { .. }
                    ))
                ),
                "waiting commit must report recovery, not success: {result:?}"
            );
            assert!(coordinator.is_fenced());
        });
    }
}
