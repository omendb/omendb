//! Bounded, single-installer store for qualifying resident physical replay.
//!
//! Structural edits survive their installer. The first committed write
//! publishes each object's logical existence. Live spill is disposable.
//! WAL and undo recycling requires exclusive writer ownership.

mod group;
pub(super) mod overflow;
mod pressure;
pub use pressure::{ResidentEpochUsage, ResidentPressure, ResidentReaders, ResidentWriterUsage};
mod redo;
mod shared;
pub use shared::{ResidentAccess, SharedResidentDatabase};
mod spill;
mod wait;
pub use wait::{ResidentRecheck, ResidentWait};
#[cfg(test)]
mod tests;

use super::*;
use durable_fs::SyncClass;
use std::borrow::Cow;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

const FRAMES: usize = 512;
const OBJECTS: usize = 32;
const MAX_WRITES: usize = 32;
const PREPARATION_SLOTS: usize = 2;
const MAX_INSTALLS: u64 = 128;

// The checkpoint and every installation name one immutable layout.
// Tiny is a pressure fixture, never a second user-selectable format.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Layout {
    #[default]
    Standard,
    #[cfg(test)]
    Tiny,
}

impl Layout {
    const fn magic(self) -> &'static [u8; 4] {
        match self {
            Self::Standard => b"RD11",
            #[cfg(test)]
            Self::Tiny => b"T511",
        }
    }

    const fn page_bytes(self) -> usize {
        match self {
            Self::Standard => 4096,
            #[cfg(test)]
            Self::Tiny => 512,
        }
    }

    const fn image_bytes(self) -> u64 {
        page_image::page_image_bytes(self.page_bytes() as u32).expect("fixed image size")
    }

    // A new epoch needs at most one rollback image per physical head.
    const fn base_undo(self) -> usize {
        FRAMES * (self.page_bytes() / mvcc::RECORD_HEADER_SIZE)
    }

    const fn undo(self) -> undo_store::UndoLimits {
        undo_store::UndoLimits {
            records: self.base_undo() + MAX_INSTALLS as usize * MAX_WRITES,
            payload: self.page_bytes() / 4,
        }
    }

    const fn config(self) -> SegmentedLogConfig {
        SegmentedLogConfig {
            segment_bytes: self.wal_bytes(),
            sync_class: SyncClass::KernelBarrier,
        }
    }
}

/// Per-open admission ceilings, independent of the format's lifetime limits.
/// Smaller budgets can refuse even one write. Recovery and checkpointing
/// do not require a new installation grant.
#[derive(Debug, Clone, Copy)]
pub struct ResidentLimits {
    /// Active and not-yet-retired statuses. One disables group admission.
    pub owners: usize,
    /// Maximum distinct pages awaiting owner resolution.
    pub cleanup_pages: usize,
    /// Bytes from the selected checkpoint's replay floor through the
    /// worst-case end of the proposed installation and all pending outcomes.
    pub pinned_wal_bytes: u64,
}

impl Default for ResidentLimits {
    fn default() -> Self {
        Self {
            owners: PREPARATION_SLOTS,
            cleanup_pages: FRAMES,
            pinned_wal_bytes: Layout::Standard.wal_bytes(),
        }
    }
}

/// A trusted lower bound retained independently of the store. Valid only
/// for one unforked store history. This is not a digest or a commit vote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResidentRecoveryFloor {
    pub store: StoreIncarnation,
    pub cut: CommitSeq,
}

#[derive(Debug, thiserror::Error)]
pub enum ResidentError {
    #[error("resident recovery reached {recovered:?}, below required prefix {required:?}")]
    RecoveryBehind {
        required: CommitSeq,
        recovered: CommitSeq,
    },
    #[error("resident transaction cancelled before commit")]
    Cancelled,
    #[error("resident admission wait timed out")]
    WaitTimeout,
    #[error("a resident object read by this snapshot has changed")]
    SerializationFailure,
    #[error("resident transaction exceeds object, record or installation limits")]
    Limit,
    #[error("resident batch exceeds the page grant even in an empty store")]
    BatchTooLarge,
    #[error("resident installation or page grants exhausted; rotation may free space")]
    RotationRequired,
    #[error("resident batch cannot fit beside the retained data in a fresh epoch")]
    PagePressure,
    #[error("resident owner budget exhausted")]
    OwnerPressure,
    #[error("resident cleanup page budget exhausted")]
    CleanupPressure,
    #[error("resident pinned WAL budget exhausted")]
    WalPressure,
    #[error("resident checkpoint needs {required} copy bytes")]
    CopyPressure { required: u64 },
    #[error("a reader still pins the retired epoch")]
    EpochPressure,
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
    Image(#[from] PageStoreError),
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

/// One write. Object IDs are 1..=32; None installs a tombstone.
/// RD11 permits keys up to 955 bytes and values up to 64 KiB. Values
/// exceeding the combined 955-byte inline budget use immutable pages.
pub struct ResidentWrite<'a> {
    pub object: StorageObjectId,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

// Directory words are zero for a failed creation, tagged for an installer,
// and otherwise the first committed creation CSN.
const PENDING: u64 = 1 << 63;
const _: () = assert!((u32::MAX as u64 + 1) * MAX_INSTALLS < PENDING);

struct Object {
    creator: AtomicU64,
    tree: BTreeObject,
}

type Directory = [OnceLock<Object>; OBJECTS];

trait ResidentLog: LogDevice {
    fn segment(&self) -> &SegmentedFileLogDevice;
    fn reserve(&self, append: u64) -> io::Result<()>;
}

impl ResidentLog for SegmentedFileLogDevice {
    fn segment(&self) -> &SegmentedFileLogDevice {
        self
    }
    fn reserve(&self, append: u64) -> io::Result<()> {
        self.reserve_resident(append)
    }
}

// Reserve the remaining epoch growth once per writable handle. A failed
// second reservation must not repeat the first physical allocation on retry.
enum Reservation {
    Wal { free_pages: usize },
    Undo,
    Ready,
}

impl Reservation {
    fn ensure(&mut self, core: &Core, slots: u64) -> io::Result<()> {
        if let Self::Wal { free_pages } = self {
            core.wal.reserve(core.layout.growth(slots, *free_pages))?;
            *self = Self::Undo;
        }
        if matches!(self, Self::Undo) {
            // The rollback prefix and previous installers are already
            // materialized. A future effect appends at most one frame.
            let future = undo_store::UndoLimits {
                records: slots as usize * MAX_WRITES,
                payload: core.layout.undo().payload,
            };
            core.undo.reserve_resident(future)?;
            *self = Self::Ready;
        }
        Ok(())
    }
}

// Each slot covers a full private batch through submission. Dropping a
// preparer cannot abandon an owner, snapshot, intent or frame reservation.
struct Preparation {
    reads: Option<ReadSet>,
    writes: u32,
    effects: Vec<write_set::PrivateEffect>,
    chunks: usize,
    _slot: PreparationSlot,
}

// A provisional object may disappear during repacking. Count its root
// against the actual directory at each admission boundary.
#[derive(Clone, Copy)]
struct PageDemand {
    writes: u32,
    allocations: usize,
}

impl PageDemand {
    fn fits(self, free: usize, present: impl Fn(usize) -> bool) -> bool {
        let missing = (0..OBJECTS)
            .filter(|&i| self.writes & (1 << i) != 0 && !present(i))
            .count();
        self.allocations + missing <= free
    }
}

struct PreparationSlot(Arc<AtomicUsize>);

impl Drop for PreparationSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

const _: () = assert!(OBJECTS <= u32::BITS as usize);

#[derive(Clone, Copy)]
struct ReadSet {
    cut: CommitSeq,
    objects: u32,
}

// An ambiguous WAL append or selector publication requires exclusive reopen.
struct RecoveryFence<'a>(Option<&'a RuntimeAdmission>);

impl Drop for RecoveryFence<'_> {
    fn drop(&mut self) {
        if let Some(admission) = self.0 {
            admission.require_recovery();
        }
    }
}

impl Core {
    // Resolve before planning: the seal counts against replay debt and
    // a maintenance checkpoint must be able to advance past the loser.
    fn finish_recovery(&self) -> Result<(), ResidentError> {
        let mut seal = self.seal.lock().map_err(|_| ResidentError::Fenced)?;
        let Some(outcome) = seal.as_ref() else {
            return Ok(());
        };
        self.admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        let bytes = outcome.to_bytes()?;
        self.wal.reserve(redo::OUTCOME)?;
        let mut fence = RecoveryFence(Some(&self.admission));
        self.wal.sync_through(self.wal.append(&bytes)?)?;
        *seal = None;
        fence.0 = None;
        Ok(())
    }
}

struct Writer {
    // No snapshot predates this open. The single decision lane updates
    // these marks before certifying the next member, not at publication.
    last_write: [CommitSeq; OBJECTS],
    reservation: Reservation,
    checkpoint_reserve: Option<std::fs::File>,
    epoch_limit: u64,
    last_owner: u64,
    // A group's first member is already folded into the pages, but an
    // in-flight reader may still hold a copy of its original owner tag.
    folded: Option<TxnId>,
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
/// an all-pages split cascade, inside one segment. Process-loss scope only.
pub struct ResidentDatabase {
    worker: group::Worker,
    preparing: Arc<AtomicUsize>,
    checkpoint: Mutex<()>,
    retired: Weak<ReadEpoch>,
    core: Arc<Core>,
}

// Only exclusive recovery may reap neighbouring epochs. In particular a
// freshly assembled rotation candidate still has a live predecessor.
enum EpochStart {
    Reopen(redo::ValidatedReplay, usize),
    Fresh(redo::ValidatedReplay, usize),
}

struct Core {
    layout: Layout,
    limits: ResidentLimits,
    wal: Arc<dyn ResidentLog>,
    replay_floor: AtomicU64,
    #[cfg(test)]
    before_capture: OnceLock<fn(&BufferPool)>,
    window: Mutex<group::Window>,
    waits: wait::Waits,
    // Serialize only the restart seal, not checkpoint capture against live writers.
    seal: Mutex<Option<LogRecord>>,
    writer: Mutex<Writer>,
    appender: CommitAppender,
    intents: WriteIntentTable,
    read: Arc<ReadEpoch>,
}

// The worker and its views share exactly one version graph. Only the
// writer owns the WAL, appender and installation grants.
impl std::ops::Deref for Core {
    type Target = ReadEpoch;

    fn deref(&self) -> &ReadEpoch {
        &self.read
    }
}

struct ReadEpoch {
    id: u64,
    buffer: BufferPool,
    objects: Directory,
    // Every possible cut, including the empty prefix, has a distinct
    // slot for this open. Readers at the same cut share one lease.
    open_cut: CommitSeq,
    leases: Mutex<[Weak<CommitSeq>; MAX_INSTALLS as usize + 1]>,
    copies: RwLock<()>,
    undo: UndoStore,
    statuses: TransactionStatusTable,
    frontier: VisibilityFrontier,
    admission: RuntimeAdmission,
}

impl ResidentDatabase {
    pub fn create(path: &Path) -> Result<Self, ResidentError> {
        Self::create_with_limits(path, ResidentLimits::default())
    }

    pub fn create_with_limits(path: &Path, limits: ResidentLimits) -> Result<Self, ResidentError> {
        Self::create_layout(path, limits, Layout::Standard)
    }

    fn create_layout(
        path: &Path,
        limits: ResidentLimits,
        layout: Layout,
    ) -> Result<Self, ResidentError> {
        let store = StoreDirectory::create(path)?;
        let config = layout.config();
        let undo = UndoStore::create(&store, config.sync_class)?;
        let wal = Arc::new(SegmentedFileLogDevice::create(&store, config)?);
        let base = redo::seed_record(layout, undo.store(), 0, 0, Default::default()).to_bytes()?;
        wal.sync_through(wal.append(&base)?)?;
        let (state, floor) = redo::initialize(layout, &wal)?;
        Self::assemble(undo, wal, EpochStart::Fresh(state, floor), limits)
    }

    /// Spill unpinned pages to disposable storage and release their memory.
    /// Returns the number evicted. Readers may reload them immediately.
    /// This neither checkpoints the store nor increases its logical limits.
    pub fn trim_cache(&self) -> Result<usize, ResidentError> {
        self.core
            .admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        Ok(self.core.buffer.trim()?)
    }

    /// Publish a physical restart base and return its complete decision
    /// prefix. This can include decisions still awaiting live publication.
    /// This retains the epoch's WAL and undo files. See also [Self::recycle].
    pub fn checkpoint(&self) -> Result<CommitSeq, ResidentError> {
        self.checkpoint_with_budget(u64::MAX)
    }

    /// Limit the encoded bytes of the new manifest and replacement images.
    /// CopyPressure leaves the replay floor unchanged. The required byte
    /// count describes this cut; concurrent writes can change it on retry.
    /// A pending recovery abort is synced even with a zero copy budget.
    pub fn checkpoint_with_budget(&self, bytes: u64) -> Result<CommitSeq, ResidentError> {
        let _guard = self.checkpoint.try_lock().map_err(|err| match err {
            std::sync::TryLockError::WouldBlock => ResidentError::Busy,
            std::sync::TryLockError::Poisoned(_) => ResidentError::Fenced,
        })?;
        self.core
            .admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        self.core.finish_recovery()?;
        let (cut, floor) = redo::checkpoint(&self.core, bytes)?;
        // Only a confirmed manifest publication releases replay debt.
        self.core
            .replay_floor
            .store(floor as u64, Ordering::Release);
        Ok(cut)
    }

    /// Recover readable state without growing the WAL. The first write or
    /// checkpoint may need space to seal a recovered abort before proceeding.
    pub fn open(path: &Path) -> Result<Self, ResidentError> {
        Self::open_with_limits(path, ResidentLimits::default())
    }

    pub fn open_with_limits(path: &Path, limits: ResidentLimits) -> Result<Self, ResidentError> {
        Self::recover_store(StoreDirectory::open(path, None)?, CommitSeq::new(0), limits)
    }

    /// Require recovery through an independently recorded visible cut.
    /// A wrong store or shorter prefix is refused before tail repair or
    /// reclamation. Do not retry without the floor after a refusal.
    pub fn open_at_least(
        path: &Path,
        floor: ResidentRecoveryFloor,
        limits: ResidentLimits,
    ) -> Result<Self, ResidentError> {
        Self::recover_store(
            StoreDirectory::open(path, Some(floor.store))?,
            floor.cut,
            limits,
        )
    }

    fn recover_store(
        store: StoreDirectory,
        minimum: CommitSeq,
        limits: ResidentLimits,
    ) -> Result<Self, ResidentError> {
        let (wal, undo, recovered) = redo::open_epoch(&store, minimum)?;
        Self::assemble(undo, Arc::new(wal), recovered, limits)
    }

    /// Replace the selected WAL and undo files with a fresh epoch. Requires
    /// exclusive offline access. An error can follow successful publication:
    /// reopen by path to discover the selected epoch before retrying.
    pub fn recycle(path: &Path) -> Result<CommitSeq, ResidentError> {
        Self::recycle_with_budget(path, u64::MAX)
    }

    /// Limit encoded copy bytes including the successor WAL and undo files.
    pub fn recycle_with_budget(path: &Path, bytes: u64) -> Result<CommitSeq, ResidentError> {
        let store = StoreDirectory::open(path, None)?;
        redo::recycle(&store, CommitSeq::new(0), bytes)
    }

    /// Apply the same independent lower bound as [Self::open_at_least]
    /// before offline recovery can repair or replace an epoch.
    pub fn recycle_at_least(
        path: &Path,
        floor: ResidentRecoveryFloor,
        bytes: u64,
    ) -> Result<CommitSeq, ResidentError> {
        let store = StoreDirectory::open(path, Some(floor.store))?;
        redo::recycle(&store, floor.cut, bytes)
    }

    fn assemble(
        mut undo: UndoStore,
        wal: Arc<dyn ResidentLog>,
        start: EpochStart,
        limits: ResidentLimits,
    ) -> Result<Self, ResidentError> {
        let (validated, floor, reopening) = match start {
            EpochStart::Reopen(state, floor) => (state, floor, true),
            EpochStart::Fresh(state, floor) => (state, floor, false),
        };
        let replay = validated.replay();
        let layout = replay.layout;
        let spill = Arc::new(spill::Scratch::new(wal.segment(), layout));
        let buffer = BufferPool::spillable(FRAMES, layout.page_bytes(), spill)?;
        let free_pages = replay.free_pages();
        let epoch_limit = replay.start_owner + MAX_INSTALLS;
        let undo_digest = replay.undo_digest;
        let cut = replay.cut;
        let statuses = TransactionStatusTable::new();
        let last_owner = replay.last_owner;
        let (objects, retained, seal) = validated.install(&buffer)?;
        if reopening {
            #[cfg(test)]
            tests::checkpoint::stage("materialized");
            redo::reclaim(wal.segment())?;
        }
        undo.trim_resident_tail(retained, undo_digest)?;
        let core = Arc::new(Core {
            layout,
            limits,
            wal: wal.clone(),
            replay_floor: AtomicU64::new(floor as u64),
            #[cfg(test)]
            before_capture: OnceLock::new(),
            window: Mutex::new(group::Window::Idle),
            waits: wait::Waits::default(),
            seal: Mutex::new(seal),
            writer: Mutex::new(Writer {
                last_write: [cut; OBJECTS],
                reservation: Reservation::Wal { free_pages },
                checkpoint_reserve: None,
                epoch_limit,
                last_owner,
                folded: None,
                changed: Vec::with_capacity(limits.cleanup_pages.min(FRAMES)),
            }),
            read: Arc::new(ReadEpoch {
                id: wal.segment().resident_epoch(),
                buffer,
                objects,
                open_cut: cut,
                leases: Mutex::new(std::array::from_fn(|_| Weak::new())),
                copies: RwLock::new(()),
                undo,
                statuses,
                frontier: VisibilityFrontier::new(cut),
                admission: RuntimeAdmission::new(),
            }),
            appender: CommitAppender::new(Arc::new(DurableLog::new(wal)), cut),
            intents: WriteIntentTable::new(),
        });
        let worker = group::Worker::start(core.clone())?;
        Ok(Self {
            worker,
            preparing: Arc::new(AtomicUsize::new(0)),
            checkpoint: Mutex::new(()),
            retired: Weak::new(),
            core,
        })
    }
}

impl Core {
    // Sample once per installation, never holding registration across
    // undo I/O. Later registrations cannot acquire an older prefix: this
    // worker published the prior group before taking this same mutex.
    fn leased_cuts(&self) -> Result<Vec<CommitSeq>, ResidentError> {
        let slots = self.leases.lock().map_err(|_| ResidentError::Fenced)?;
        Ok(slots
            .iter()
            .filter_map(Weak::upgrade)
            .map(|cut| *cut)
            .collect())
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
        self.resolve_pages(writer, commit, prior_cut)?;
        // All new copies are terminal now. Quiesce only to retire the
        // status; readers may run throughout the page rewrites above.
        let _exclusive = self.copies.write().map_err(|_| ResidentError::Fenced)?;
        if let Some(first) = writer.folded.take() {
            self.statuses.retire_terminal(first)?;
        }
        self.statuses.retire_terminal(owner)?;
        Ok(())
    }

    fn resolve_pages(
        &self,
        writer: &mut Writer,
        commit: Option<CommitSeq>,
        prior_cut: CommitSeq,
    ) -> Result<(), ResidentError> {
        let owner = TxnId::new(writer.last_owner);
        for key in writer.changed.drain(..) {
            if overflow::is_chunk(key) {
                continue;
            }
            let page = self.buffer.pin(key)?;
            let resolved = BTreeObject::resolve_resident(
                key.page(),
                &page.read()?,
                owner,
                commit,
                prior_cut,
                |_| {},
            )?;
            if let Some(bytes) = resolved {
                page.write()?.copy_from_slice(&bytes);
            }
        }
        for obj in self.objects.iter().filter_map(OnceLock::get) {
            if obj.creator.load(Ordering::Acquire) == (PENDING | owner.get()) {
                obj.creator
                    .store(commit.map_or(0, CommitSeq::get), Ordering::Release);
            }
        }
        Ok(())
    }
}

impl ResidentDatabase {
    /// Accept 1–32 writes; first use creates an object in this decision.
    /// A disjoint batch can join one in-progress installation for a shared
    /// WAL sync. Each caller still owns a distinct commit result. Contention
    /// outside the join window returns Busy. At most 128 installations
    /// (including durable losers) fit one epoch.
    pub fn commit(&self, writes: &[ResidentWrite<'_>]) -> Result<CommitPosition, ResidentError> {
        let cancel = AtomicBool::new(false);
        let prepared = self.prepare(writes, &cancel)?;
        self.submit(prepared, None)
    }

    /// A cancellable caller can lead a group. The installer retains its
    /// own handle to the cancellation flag. Cancellation is sampled after
    /// installation, before staging any follower that may move these heads.
    pub fn commit_cancellable(
        &self,
        writes: &[ResidentWrite<'_>],
        cancel: &Arc<AtomicBool>,
    ) -> Result<CommitPosition, ResidentError> {
        let prepared = self.prepare(writes, cancel)?;
        self.submit(prepared, Some(cancel))
    }

    fn prepare(
        &self,
        writes: &[ResidentWrite<'_>],
        cancel: &AtomicBool,
    ) -> Result<Preparation, ResidentError> {
        self.core
            .admission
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
        let credit = PreparationSlot(self.preparing.clone());
        // The envelope is fixed-width for every owner, ordinal and undo ID.
        // Validate even superseded inputs without inventing a provisional ID.
        let scratch = [0u8; Layout::Standard.page_bytes()];
        let page_bytes = self.core.layout.page_bytes();
        let mut objects = 0;
        for write in writes {
            objects |= 1 << slot(write.object)?;
            let len = write.value.map_or(0, <[u8]>::len);
            if write.key.len() > page_bytes || len > overflow::MAX_VALUE {
                return Err(ResidentError::Limit);
            }
            let len = if overflow::chunks(page_bytes, write.key, len) == 0 {
                len
            } else {
                0
            };
            let encoded = scratch
                .get(..mvcc::RECORD_HEADER_SIZE + len)
                .ok_or(BTreeError::EntryTooLarge)?;
            BTreeObject::check_inline(&self.core.buffer, write.key, encoded)?;
        }
        let mut chunks = 0;
        let effects = write_set::final_indices(writes.iter().map(|w| (w.object, w.key)))
            .map(|index| {
                let write = &writes[index];
                chunks +=
                    overflow::chunks(page_bytes, write.key, write.value.map_or(0, <[u8]>::len));
                write_set::PrivateEffect {
                    object: write.object,
                    ordinal: index as u32,
                    key: write.key.to_vec(),
                    value: write.value.map(<[u8]>::to_vec),
                }
            })
            .collect();
        Ok(Preparation {
            reads: None,
            writes: objects,
            chunks,
            effects,
            _slot: credit,
        })
    }

    pub fn snapshot(&self) -> ResidentSnapshot<'_> {
        ResidentSnapshot {
            db: SnapshotTarget::Direct(self),
            view: ResidentReader::new(Cow::Borrowed(&self.core.read)),
        }
    }

    /// Pin a read-only cut independently of the writer handle. This keeps
    /// the directory locked even if the writer is dropped.
    pub fn reader(&self) -> ResidentReader<'static> {
        ResidentReader::new(Cow::Owned(self.core.read.clone()))
    }
}

impl<'a> ResidentReader<'a> {
    fn new(core: Cow<'a, Arc<ReadEpoch>>) -> Self {
        // Sampling before registration could race an installer that
        // already sees a newer cut and bypasses this reader's version.
        let mut leases = core.leases.lock().unwrap_or_else(|e| e.into_inner());
        let cut = core.frontier.snapshot();
        let slot = &mut leases[(cut.get() - core.open_cut.get()) as usize];
        let lease = slot.upgrade().unwrap_or_else(|| {
            let lease = Arc::new(cut);
            *slot = Arc::downgrade(&lease);
            lease
        });
        drop(leases);
        Self {
            core,
            observed: AtomicU32::new(0),
            lease,
        }
    }
}

/// A read-only cut. Owned views pin their epoch across writer rotation.
pub struct ResidentReader<'a> {
    core: Cow<'a, Arc<ReadEpoch>>,
    observed: AtomicU32,
    lease: Arc<CommitSeq>,
}

enum SnapshotTarget<'a> {
    Direct(&'a ResidentDatabase),
    Shared(&'a SharedResidentDatabase),
}

/// A snapshot that can also submit a conditional write to its own epoch.
pub struct ResidentSnapshot<'a> {
    db: SnapshotTarget<'a>,
    view: ResidentReader<'a>,
}

impl<'a> std::ops::Deref for ResidentSnapshot<'a> {
    type Target = ResidentReader<'a>;
    fn deref(&self) -> &Self::Target {
        &self.view
    }
}

impl ResidentSnapshot<'_> {
    /// Commit blind writes conditional on this view's reads. Every point,
    /// absence, range and creation check observes the whole object, so a
    /// disjoint key in that object can also cause SerializationFailure.
    /// Retry with a fresh snapshot and new reads, not just the writes.
    pub fn commit(self, writes: &[ResidentWrite<'_>]) -> Result<CommitPosition, ResidentError> {
        let reads = ReadSet {
            cut: self.cut(),
            objects: self.view.observed.into_inner(),
        };
        let dispatch = |db: &ResidentDatabase| {
            // Rotation resets per-object certification evidence. Equal
            // CSNs across the handoff cannot validate a retired read.
            if !Arc::ptr_eq(&db.core.read, &self.view.core) {
                return Err(ResidentError::SerializationFailure);
            }
            let mut prepared = db.prepare(writes, &AtomicBool::new(false))?;
            prepared.reads = Some(reads);
            db.dispatch(prepared, None)
        };
        let reply = match self.db {
            SnapshotTarget::Direct(db) => dispatch(db)?,
            SnapshotTarget::Shared(shared) => dispatch(&*shared.current()?)?,
        };
        group::complete(reply)
    }
}

impl ResidentReader<'_> {
    pub fn cut(&self) -> CommitSeq {
        *self.lease
    }

    /// Bind this reader's visible prefix to its store, not to a recyclable
    /// WAL segment. The caller is responsible for independent retention.
    pub fn recovery_floor(&self) -> ResidentRecoveryFloor {
        ResidentRecoveryFloor {
            store: self.core.undo.store(),
            cut: self.cut(),
        }
    }

    fn object(&self, id: StorageObjectId) -> Result<Option<&Object>, ResidentError> {
        self.core
            .admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        let index = slot(id)?;
        // Register before directory lookup, including an absent object.
        self.observed.fetch_or(1 << index, Ordering::Relaxed);
        let Some(obj) = self.core.objects[index].get() else {
            return Ok(None);
        };
        Ok(self.creation(obj)?.map(|_| obj))
    }

    fn creation(&self, obj: &Object) -> Result<Option<CommitSeq>, ResidentError> {
        let word = obj.creator.load(Ordering::Acquire);
        if word & PENDING == 0 {
            return Ok((word != 0 && word <= self.cut().get()).then_some(CommitSeq::new(word)));
        }
        let owner = TxnId::new(word & !PENDING);
        match self.core.statuses.status(owner)? {
            Some(TransactionStatus::Committed(csn)) if csn <= self.cut() => Ok(Some(csn)),
            Some(_) => Ok(None),
            None => Err(ResidentError::Invalid("missing object owner")),
        }
    }

    fn protect(&self) -> Result<std::sync::RwLockReadGuard<'_, ()>, ResidentError> {
        self.core.copies.read().map_err(|_| ResidentError::Fenced)
    }

    fn reader(&self) -> OrderedMvccReader<'_> {
        let core = &self.core;
        OrderedMvccReader::new(&core.admission, &core.statuses, &core.undo)
    }

    pub fn created_at(&self, id: StorageObjectId) -> Result<Option<CommitSeq>, ResidentError> {
        let _copies = self.protect()?;
        self.object(id)?.map_or(Ok(None), |obj| self.creation(obj))
    }

    /// Return the value visible at this cut. A visible deletion stops
    /// history traversal but, like a key never inserted, returns None.
    pub fn lookup(
        &self,
        id: StorageObjectId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ResidentError> {
        let _copies = self.protect()?;
        let Some(Object { tree, .. }) = self.object(id)? else {
            return Ok(None);
        };
        Ok(
            match self
                .reader()
                .lookup(tree, &self.core.buffer, key, None, self.cut())?
            {
                MvccLookup::Found(value) => Some(value),
                MvccLookup::Deleted | MvccLookup::NotFound => None,
            },
        )
    }

    pub fn range(
        &self,
        id: StorageObjectId,
        start: &[u8],
        end: &[u8],
    ) -> Result<OrderedKeyValueBatch, ResidentError> {
        let mut rows = Vec::new();
        for batch in self.range_batches(id, start, end)? {
            rows.extend(batch?);
        }
        Ok(rows)
    }

    /// Scan at this cut in batches of up to 64 visible rows. Between
    /// batches the cursor keeps the lease, not a frame or raw record pin.
    pub fn range_batches(
        &self,
        id: StorageObjectId,
        start: &[u8],
        end: &[u8],
    ) -> Result<ResidentRange<'_>, ResidentError> {
        let _copies = self.protect()?;
        let source = self.object(id)?.map(|obj| {
            let tree = &obj.tree;
            (
                tree,
                self.reader()
                    .range_cursor(tree, start, end, None, self.cut()),
            )
        });
        Ok(ResidentRange { view: self, source })
    }
}

/// Snapshot-bound range. Exhaustion and errors both terminate iteration.
pub struct ResidentRange<'a> {
    view: &'a ResidentReader<'a>,
    source: Option<(&'a BTreeObject, OrderedMvccRangeCursor)>,
}

impl Iterator for ResidentRange<'_> {
    type Item = Result<OrderedKeyValueBatch, ResidentError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (tree, mut cursor) = self.source.take()?;
        let batch = self.view.protect().and_then(|_copies| {
            Ok(cursor.next_batch(&self.view.reader(), tree, &self.view.core.buffer, 64)?)
        });
        if let Ok(rows) = &batch {
            if rows.is_empty() {
                return None;
            }
            if !cursor.is_done() {
                self.source = Some((tree, cursor));
            }
        }
        Some(batch)
    }
}
