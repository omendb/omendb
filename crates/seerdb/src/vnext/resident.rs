//! Bounded, single-installer store for qualifying resident physical replay.
//!
//! Structural edits survive their installer. The first committed write
//! publishes each object's logical existence. There is no page writeback,
//! log recycling, object deletion or user-visible prepared transaction.

mod redo;
#[cfg(test)]
mod tests;

use super::*;
use durable_fs::SyncClass;
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, TryLockError};

const FRAMES: usize = 512;
const PAGE_BYTES: usize = 512;
const OBJECTS: usize = 32;
const MAX_WRITES: usize = 32;
const PREPARATION_SLOTS: usize = 2;
const MAX_INSTALLS: u64 = 128;
// At most one before-image per input effect. Even a failed installation
// owns its slot until recovery trims any unreferenced tail.
const UNDO: undo_store::UndoLimits = undo_store::UndoLimits {
    records: MAX_INSTALLS as usize * MAX_WRITES,
    payload: PAGE_BYTES / 4,
};
const CONFIG: SegmentedLogConfig = SegmentedLogConfig {
    segment_bytes: redo::WAL_BYTES,
    sync_class: SyncClass::KernelBarrier,
};

#[derive(Debug, thiserror::Error)]
pub enum ResidentError {
    #[error("resident transaction cancelled before commit")]
    Cancelled,
    #[error("resident transaction exceeds object, record or installation limits")]
    Limit,
    #[error("resident preparation or installation is busy")]
    Busy,
    #[error("resident store requires reopen")]
    Fenced,
    #[error("invalid resident recovery input: {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Undo(#[from] UndoStoreError),
    #[error(transparent)]
    Buffer(#[from] BufferError),
    #[error(transparent)]
    Tree(#[from] BTreeError),
    #[error(transparent)]
    Status(#[from] StatusTableError),
    #[error(transparent)]
    Commit(#[from] OrderedCommitError),
    #[error(transparent)]
    Read(#[from] OrderedMvccReadError),
    #[error(transparent)]
    Encode(#[from] LogEncodeError),
}

/// One inline write. Object IDs are 1..=32; None installs a tombstone.
pub struct ResidentWrite<'a> {
    pub object: StorageObjectId,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

// Directory words are zero for a failed creation, tagged for an installer,
// and otherwise the first committed creation CSN.
const PENDING: u64 = 1 << 63;
const _: () = assert!(MAX_INSTALLS < PENDING);

struct Object {
    creator: AtomicU64,
    tree: BTreeObject,
}

type Directory = [OnceLock<Object>; OBJECTS];
type Versions = HashMap<PageKey, FrameVersion>;

trait ResidentLog: LogDevice {
    fn reserve(&self, append: Option<u64>) -> io::Result<()>;
}

impl ResidentLog for SegmentedFileLogDevice {
    fn reserve(&self, append: Option<u64>) -> io::Result<()> {
        self.reserve_resident(append)
    }
}

// Reserve the fixed lifetime envelope once per writable handle. A failed
// second reservation must not repeat the first physical allocation on retry.
enum Reservation {
    Wal(Arc<dyn ResidentLog>),
    Undo,
    Ready,
}

impl Reservation {
    fn ensure(&mut self, undo: &UndoStore) -> io::Result<()> {
        if let Self::Wal(wal) = self {
            wal.reserve(None)?;
            *self = Self::Undo;
        }
        if matches!(self, Self::Undo) {
            undo.reserve_resident(UNDO)?;
            *self = Self::Ready;
        }
        Ok(())
    }
}

// Each slot covers a full private batch through submission. Dropping a
// preparer cannot abandon an owner, snapshot, intent or frame reservation.
struct Preparation<'a> {
    effects: Vec<write_set::PrivateEffect>,
    _slot: PreparationSlot<'a>,
}

struct PreparationSlot<'a>(&'a AtomicUsize);

impl Drop for PreparationSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// The only input that can bypass logical WAL normalization. Construction
/// stays with the resident runtime and its exclusive writer grant.
pub(super) struct PhysicalInstall<'a> {
    pub effects: &'a [FinalEffect],
    db: &'a ResidentDatabase,
    writer: &'a mut Writer,
    cancel: &'a AtomicBool,
}

impl<'a> PhysicalInstall<'a> {
    pub fn capture(self) -> Result<(Vec<u8>, &'a AtomicBool), OrderedCommitError> {
        Ok((redo::capture(self.db, self.writer)?, self.cancel))
    }
}

struct Writer {
    reservation: Reservation,
    last_owner: u64,
    versions: Versions,
    // Preallocated before admission. With one writer, final changed pages
    // include every split destination and no move can race list closure.
    changed: Vec<PageKey>,
}

fn descriptor(id: StorageObjectId) -> StorageObjectDescriptor {
    StorageObjectDescriptor::new(id, ObjectAuthority::Authoritative)
}

fn slot(id: StorageObjectId) -> Result<usize, ResidentError> {
    if !(1..=OBJECTS as u64).contains(&id.get()) {
        return Err(ResidentError::Limit);
    }
    Ok(id.get() as usize - 1)
}

/// Experimental resident store. Fixed limits keep every decision, including
/// an all-pages split cascade, inside segment zero. Process-loss scope only.
pub struct ResidentDatabase {
    buffer: BufferPool,
    objects: Directory,
    preparing: AtomicUsize,
    writer: Mutex<Writer>,
    copies: RwLock<()>,
    undo: UndoStore,
    appender: CommitAppender,
    statuses: TransactionStatusTable,
    frontier: VisibilityFrontier,
    intents: WriteIntentTable,
    admission: RuntimeAdmission,
}

impl ResidentDatabase {
    pub fn create(path: &Path) -> Result<Self, ResidentError> {
        let store = StoreDirectory::create(path)?;
        let undo = UndoStore::create(&store, CONFIG.sync_class)?;
        let wal = Arc::new(SegmentedFileLogDevice::create(&store, CONFIG)?);
        let base = redo::base(store.incarnation()).to_bytes()?;
        wal.sync_through(wal.append(&base)?)?;
        Self::assemble(undo, wal, redo::Replay::default())
    }

    pub fn open(path: &Path) -> Result<Self, ResidentError> {
        let store = StoreDirectory::open(path, None)?;
        let wal = Arc::new(SegmentedFileLogDevice::open_resident(&store, CONFIG)?);
        let undo = UndoStore::open_bounded(&store, CONFIG.sync_class, Some(UNDO))?;
        let recovered = redo::Replay::read(&wal, &undo)?;
        Self::assemble(undo, wal, recovered)
    }

    fn assemble(
        mut undo: UndoStore,
        wal: Arc<dyn ResidentLog>,
        mut replay: redo::Replay,
    ) -> Result<Self, ResidentError> {
        let buffer = BufferPool::resident(FRAMES, PAGE_BYTES)?;
        let objects = std::array::from_fn(|_| OnceLock::new());
        let mut versions = HashMap::with_capacity(FRAMES);
        let cut = replay.cut;
        let statuses = TransactionStatusTable::new();
        let last_owner = replay.last_owner;
        let seal = replay.seal.take();
        let retained = replay.install(&buffer, &objects, &mut versions)?;
        if let Some(outcome) = seal {
            wal.reserve(Some(redo::OUTCOME))?;
            wal.sync_through(wal.append(&outcome.to_bytes()?)?)?;
        }
        undo.trim_resident_tail(retained)?;
        Ok(Self {
            buffer,
            objects,
            preparing: AtomicUsize::new(0),
            writer: Mutex::new(Writer {
                reservation: Reservation::Wal(wal.clone()),
                last_owner,
                versions,
                changed: Vec::with_capacity(FRAMES),
            }),
            copies: RwLock::new(()),
            undo,
            appender: CommitAppender::new(Arc::new(DurableLog::new(wal)), cut),
            statuses,
            frontier: VisibilityFrontier::new(cut),
            intents: WriteIntentTable::new(),
            admission: RuntimeAdmission::new(),
        })
    }

    // Drain before any new writer can move a head or copy it to undo.
    // Readers that copied an unresolved record must finish resolving it first.
    fn drain(&self, writer: &mut Writer) -> Result<(), ResidentError> {
        if writer.changed.is_empty() {
            return Ok(());
        }
        let owner = TxnId::new(writer.last_owner);
        let commit = match self.statuses.status(owner)? {
            Some(TransactionStatus::Committed(csn)) => Some(csn),
            Some(TransactionStatus::Aborted) => None,
            _ => return Err(ResidentError::Invalid("missing terminal owner")),
        };
        let prior_cut =
            CommitSeq::new(self.frontier.snapshot().get() - u64::from(commit.is_some()));
        for key in writer.changed.drain(..) {
            let page = self.buffer.pin(key)?;
            let resolved =
                BTreeObject::resolve_resident(key.page(), &page.read()?, owner, commit, prior_cut)?;
            if let Some(bytes) = resolved {
                page.write()?.copy_from_slice(&bytes);
                // Replay performs the identical rewrite; it is not a new delta.
                writer.versions.insert(key, page.stable_version()?);
            }
        }
        for obj in self.objects.iter().filter_map(OnceLock::get) {
            if obj.creator.load(Ordering::Acquire) == (PENDING | owner.get()) {
                obj.creator
                    .store(commit.map_or(0, CommitSeq::get), Ordering::Release);
            }
        }
        // All new copies are terminal now. Quiesce only to retire the
        // status; readers may run throughout the page rewrites above.
        let _exclusive = self.copies.write().map_err(|_| ResidentError::Fenced)?;
        self.statuses.retire_terminal(owner)?;
        Ok(())
    }

    /// Accept 1–32 writes; first use creates an object in this decision.
    /// At most 128 installations (including durable losers) fit this format.
    pub fn commit(&self, writes: &[ResidentWrite<'_>]) -> Result<CommitPosition, ResidentError> {
        self.commit_cancellable(writes, &AtomicBool::new(false))
    }

    /// Up to two callers may prepare private batches concurrently. Installation
    /// remains exclusive and nonblocking on contention. Check cancellation at
    /// preparation, installation admission and before decision submission.
    pub fn commit_cancellable(
        &self,
        writes: &[ResidentWrite<'_>],
        cancel: &AtomicBool,
    ) -> Result<CommitPosition, ResidentError> {
        let prepared = self.prepare(writes, cancel)?;
        self.install(prepared, cancel)
    }

    fn prepare(
        &self,
        writes: &[ResidentWrite<'_>],
        cancel: &AtomicBool,
    ) -> Result<Preparation<'_>, ResidentError> {
        self.admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        if cancel.load(Ordering::Acquire) {
            return Err(ResidentError::Cancelled);
        }
        if writes.is_empty() || writes.len() > MAX_WRITES {
            return Err(ResidentError::Limit);
        }
        #[allow(deprecated, reason = "try_update is unavailable on Rust 1.89")]
        self.preparing
            .fetch_update(Ordering::Acquire, Ordering::Relaxed, |used| {
                (used < PREPARATION_SLOTS).then_some(used + 1)
            })
            .map_err(|_| ResidentError::Busy)?;
        let credit = PreparationSlot(&self.preparing);
        // The envelope is fixed-width for every owner, ordinal and undo ID.
        // Validate even superseded inputs without inventing a provisional ID.
        let scratch = [0u8; PAGE_BYTES];
        for write in writes {
            slot(write.object)?;
            let len = write.value.map_or(0, <[u8]>::len);
            if write.key.len() > PAGE_BYTES || len > PAGE_BYTES {
                return Err(ResidentError::Limit);
            }
            let encoded = scratch
                .get(..mvcc::RECORD_HEADER_SIZE + len)
                .ok_or(BTreeError::EntryTooLarge)?;
            BTreeObject::check_inline(&self.buffer, write.key, encoded)?;
        }
        let effects = write_set::final_indices(writes.iter().map(|w| (w.object, w.key)))
            .map(|index| {
                let write = &writes[index];
                write_set::PrivateEffect {
                    object: write.object,
                    ordinal: index as u32,
                    key: write.key.to_vec(),
                    value: write.value.map(<[u8]>::to_vec),
                }
            })
            .collect();
        Ok(Preparation {
            effects,
            _slot: credit,
        })
    }

    fn install(
        &self,
        prepared: Preparation<'_>,
        cancel: &AtomicBool,
    ) -> Result<CommitPosition, ResidentError> {
        let mut writer = self.writer.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => ResidentError::Busy,
            TryLockError::Poisoned(_) => ResidentError::Fenced,
        })?;
        self.admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        if cancel.load(Ordering::Acquire) {
            return Err(ResidentError::Cancelled);
        }
        let next = writer.last_owner + 1;
        if next > MAX_INSTALLS {
            return Err(ResidentError::Limit);
        }
        let owner = TxnId::new(next);
        // All shared observations are made here, not at preparation time.
        let mut create = [false; OBJECTS];
        for effect in &prepared.effects {
            let index = slot(effect.object)?;
            create[index] = self.objects[index].get().is_none();
        }
        let roots = create.iter().filter(|&&new| new).count();
        self.buffer
            .check_resident_capacity(prepared.effects.len(), roots)?;
        let effects: Vec<_> = prepared
            .effects
            .into_iter()
            .map(|effect| effect.bind(owner))
            .collect();
        writer.reservation.ensure(&self.undo)?;
        if cancel.load(Ordering::Acquire) {
            return Err(ResidentError::Cancelled);
        }
        let mut attempt = Installation {
            db: self,
            resolved: false,
        };
        self.drain(&mut writer)?;
        writer.last_owner = next;
        let coordinator = OrderedCommitCoordinator::new(
            &self.admission,
            &self.appender,
            &self.statuses,
            &self.frontier,
            &self.intents,
            &self.undo,
        );
        let mut tx = coordinator.begin_write(owner)?;
        for effect in &effects {
            let object = descriptor(effect.object());
            let entry = &self.objects[slot(effect.object())?];
            if let Some(obj) = entry.get() {
                if obj.creator.load(Ordering::Acquire) == 0 {
                    obj.creator.store(PENDING | next, Ordering::Release);
                }
            } else {
                let tree = BTreeObject::create(object, &self.buffer)?;
                entry
                    .set(Object {
                        creator: AtomicU64::new(PENDING | next),
                        tree,
                    })
                    .map_err(|_| ResidentError::Fenced)?;
            }
        }
        let trees: Vec<_> = self
            .objects
            .iter()
            .filter_map(OnceLock::get)
            .map(|obj| &obj.tree)
            .collect();
        let plan = PhysicalInstall {
            effects: &effects,
            db: self,
            writer: &mut writer,
            cancel,
        };
        let result = coordinator.commit_with_images(&mut tx, &self.buffer, &trees, Some(plan));
        match result {
            Ok(position) => {
                attempt.resolved = true;
                Ok(position)
            }
            Err(OrderedCommitError::Cancelled) => {
                attempt.resolved = true;
                Err(ResidentError::Cancelled)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub fn snapshot(&self) -> ResidentSnapshot<'_> {
        ResidentSnapshot {
            db: self,
            cut: self.frontier.snapshot(),
        }
    }
}

struct Installation<'a> {
    db: &'a ResidentDatabase,
    resolved: bool,
}

impl Drop for Installation<'_> {
    fn drop(&mut self) {
        if !self.resolved {
            self.db.admission.require_recovery();
            self.db.frontier.require_recovery();
        }
    }
}

/// Retains the originating store and one contiguous visibility cut.
pub struct ResidentSnapshot<'a> {
    db: &'a ResidentDatabase,
    cut: CommitSeq,
}

impl ResidentSnapshot<'_> {
    pub fn cut(&self) -> CommitSeq {
        self.cut
    }

    fn object(&self, id: StorageObjectId) -> Result<Option<&Object>, ResidentError> {
        self.db
            .admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        let Some(obj) = self.db.objects[slot(id)?].get() else {
            return Ok(None);
        };
        Ok(self.creation(obj)?.map(|_| obj))
    }

    fn creation(&self, obj: &Object) -> Result<Option<CommitSeq>, ResidentError> {
        let word = obj.creator.load(Ordering::Acquire);
        if word & PENDING == 0 {
            return Ok((word != 0 && word <= self.cut.get()).then_some(CommitSeq::new(word)));
        }
        let owner = TxnId::new(word & !PENDING);
        match self.db.statuses.status(owner)? {
            Some(TransactionStatus::Committed(csn)) if csn <= self.cut => Ok(Some(csn)),
            Some(_) => Ok(None),
            None => Err(ResidentError::Invalid("missing object owner")),
        }
    }

    fn protect(&self) -> Result<std::sync::RwLockReadGuard<'_, ()>, ResidentError> {
        self.db.copies.read().map_err(|_| ResidentError::Fenced)
    }

    fn reader(&self) -> OrderedMvccReader<'_> {
        OrderedMvccReader::new(&self.db.admission, &self.db.statuses, &self.db.undo)
    }

    pub fn created_at(&self, id: StorageObjectId) -> Result<Option<CommitSeq>, ResidentError> {
        let _copies = self.protect()?;
        self.object(id)?.map_or(Ok(None), |obj| self.creation(obj))
    }

    pub fn lookup(&self, id: StorageObjectId, key: &[u8]) -> Result<MvccLookup, ResidentError> {
        let _copies = self.protect()?;
        let Some(Object { tree, .. }) = self.object(id)? else {
            return Ok(MvccLookup::NotFound);
        };
        Ok(self
            .reader()
            .lookup(tree, &self.db.buffer, key, None, self.cut)?)
    }

    pub fn range(
        &self,
        id: StorageObjectId,
        start: &[u8],
        end: &[u8],
    ) -> Result<OrderedKeyValueBatch, ResidentError> {
        let Some(Object { tree, .. }) = ({
            let _copies = self.protect()?;
            self.object(id)?
        }) else {
            return Ok(Vec::new());
        };
        let reader = self.reader();
        let mut cursor = reader.range_cursor(tree, start, end, None, self.cut);
        let mut rows = Vec::new();
        while !cursor.is_done() {
            let _copies = self.protect()?;
            rows.extend(cursor.next_batch(&reader, tree, &self.db.buffer, 64)?);
        }
        Ok(rows)
    }
}
