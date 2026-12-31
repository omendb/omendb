//! Safe concurrent buffer-pool baseline for the storage-kernel replacement.
//!
//! The hot cache-hit path uses a sharded translation lookup, atomic frame pin,
//! and frame-local byte latch. There is no database-wide or buffer-wide mutex.
//! Misses claim a logical page with an exact Loading frame before I/O. Other
//! misses join that load rather than reading independently. Residency is
//! published only after bytes and identity are initialized, with an installer
//! pin; load failure or unwinding retires the claim and wakes its waiters.
//!
//! This is deliberately a correctness/measurement baseline. Page translation,
//! eviction policy, byte latching, wait policy, and I/O remain replaceable
//! seams. The lifecycle itself is strict: transient writeback is not mistaken
//! for a stale translation, dirty eviction materializes before reuse, and a
//! frame slot is always identified by both slot and incarnation.

use super::frame::{FrameMeta, FramePin, FrameState, FrameTransitionError, FrameWriteLatch};
use super::ids::{FrameId, FrameIncarnation, FrameRef, PageKey};
use super::translation::{PublishResult, TranslationError, TranslationTable};
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Logical-page I/O seam below the buffer pool.
///
/// Implementations may resolve a `PageKey` through an out-of-place page map,
/// local file, page service, or test device. The buffer pool intentionally does
/// not equate a logical page ID with a physical byte offset. Future WAL/page-LSN
/// eligibility belongs below or alongside this seam, not in access methods.
pub trait PageIo: Send + Sync {
    fn read_page(&self, key: PageKey, destination: &mut [u8]) -> io::Result<()>;
    fn write_page(&self, key: PageKey, source: &[u8]) -> io::Result<()>;
}

/// Buffer-pool operation that encountered an I/O failure.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PageIoOperation {
    Read,
    Write,
}

/// Error from the vNext buffer baseline.
#[derive(Debug, thiserror::Error)]
pub enum BufferError {
    #[error("resident-only pool has no backing device")]
    NoBackingDevice,
    #[error("resident installation is already in progress")]
    ResidentWriterBusy,
    #[error("resident installation was interrupted")]
    ResidentWriterPoisoned,
    #[error("buffer pool must contain at least one frame")]
    EmptyPool,
    #[error("buffer page size must be nonzero")]
    InvalidPageSize,
    #[error("page image has {actual} bytes; buffer page size is {expected}")]
    PageSizeMismatch { expected: usize, actual: usize },
    #[error("logical page {0:?} is already loading or resident")]
    PageAlreadyClaimed(PageKey),
    #[error("buffer frame {0:?} is outside this pool")]
    FrameOutOfRange(FrameId),
    #[error("no evictable buffer frame is currently available")]
    NoVictim,
    #[error("buffer frame {frame:?} has no logical page identity")]
    MissingIdentity { frame: FrameId },
    #[error("buffer frame {frame:?} {component} lock is poisoned")]
    Poisoned {
        frame: FrameId,
        component: &'static str,
    },
    #[error("frame {frame:?} transition failed: {source}")]
    FrameTransition {
        frame: FrameId,
        #[source]
        source: FrameTransitionError,
    },
    #[error("page translation failed: {0}")]
    Translation(#[from] TranslationError),
    #[error("page I/O {operation:?} failed for {key:?}: {source}")]
    Io {
        key: PageKey,
        operation: PageIoOperation,
        #[source]
        source: io::Error,
    },
}

/// Point-in-time buffer diagnostics.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct BufferStats {
    pub hits: u64,
    pub misses: u64,
    pub translation_lookups: u64,
    pub translation_retries: u64,
    pub stale_translations: u64,
    pub writeback_waits: u64,
    pub loads: u64,
    pub load_failures: u64,
    pub new_pages: u64,
    pub load_waits: u64,
    pub pins: u64,
    pub latch_retries: u64,
    pub eviction_attempts: u64,
    pub eviction_refusals: u64,
    pub evictions: u64,
    pub writeback_attempts: u64,
    pub writeback_failures: u64,
    pub writebacks: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub occupied_frames: usize,
    pub resident_frames: usize,
    pub pinned_frames: usize,
    pub dirty_frames: usize,
    pub translation_entries: usize,
}

#[derive(Default)]
struct BufferMetrics {
    hits: AtomicU64,
    misses: AtomicU64,
    translation_lookups: AtomicU64,
    translation_retries: AtomicU64,
    stale_translations: AtomicU64,
    writeback_waits: AtomicU64,
    loads: AtomicU64,
    load_failures: AtomicU64,
    new_pages: AtomicU64,
    load_waits: AtomicU64,
    pins: AtomicU64,
    latch_retries: AtomicU64,
    eviction_attempts: AtomicU64,
    eviction_refusals: AtomicU64,
    evictions: AtomicU64,
    writeback_attempts: AtomicU64,
    writeback_failures: AtomicU64,
    writebacks: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

struct FrameSlot {
    id: FrameId,
    meta: FrameMeta,
    page: RwLock<Option<PageKey>>,
    bytes: RwLock<Box<[u8]>>,
    referenced: AtomicBool,
    load_completion: (Mutex<()>, Condvar),
}

impl FrameSlot {
    fn new(id: FrameId, page_size: usize) -> Self {
        Self {
            id,
            meta: FrameMeta::new_free(),
            page: RwLock::new(None),
            bytes: RwLock::new(vec![0u8; page_size].into_boxed_slice()),
            referenced: AtomicBool::new(false),
            load_completion: (Mutex::new(()), Condvar::new()),
        }
    }
}

enum PinAttempt<'a> {
    Pinned(FramePin<'a>),
    Busy,
    Loading,
    Stale,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum WritebackTarget {
    Resident,
    Evicting,
}

/// Fixed-frame concurrent buffer pool.
pub struct BufferPool {
    frames: Box<[FrameSlot]>,
    translation: TranslationTable,
    backing: Backing,
    clock: AtomicUsize,
    page_size: usize,
    metrics: BufferMetrics,
}

enum Backing {
    Device(Arc<dyn PageIo>),
    Resident {
        writer: Mutex<()>,
        spill: Option<Box<Spill>>,
    },
}

// A bounded logical allocation grant, independent of cache occupancy.
// Only the installer creates or writes pages. Reload and trim never change
// membership or clear an installation's WAL worklist.
struct Spill {
    io: Arc<dyn PageIo>,
    claims: Mutex<()>,
    pages: Mutex<std::collections::HashMap<PageKey, bool>>,
}

impl Backing {
    fn spill(&self) -> Option<&Spill> {
        match self {
            Self::Resident { spill, .. } => spill.as_deref(),
            Self::Device(_) => None,
        }
    }

    fn io(&self) -> Result<&dyn PageIo, BufferError> {
        match self {
            Self::Device(io) => Ok(io.as_ref()),
            Self::Resident { .. } => self
                .spill()
                .map(|s| s.io.as_ref())
                .ok_or(BufferError::NoBackingDevice),
        }
    }
}

impl BufferPool {
    /// Create a pool over a concrete logical-page I/O implementation.
    pub fn new(
        frame_count: usize,
        page_size: usize,
        io: Arc<dyn PageIo>,
    ) -> Result<Self, BufferError> {
        Self::build(frame_count, page_size, Backing::Device(io))
    }

    /// Fixed-capacity pool without a page device. Dirty images cannot escape
    /// by eviction or explicit flush. Create empty trees before use, then
    /// mutate them exclusively through the ordered commit coordinator.
    pub fn resident(frame_count: usize, page_size: usize) -> Result<Self, BufferError> {
        Self::build(
            frame_count,
            page_size,
            Backing::Resident {
                writer: Mutex::new(()),
                spill: None,
            },
        )
    }

    pub(super) fn spillable(
        frame_count: usize,
        page_size: usize,
        io: Arc<dyn PageIo>,
    ) -> Result<Self, BufferError> {
        let spill = Spill {
            io,
            claims: Mutex::new(()),
            pages: Mutex::new(std::collections::HashMap::with_capacity(frame_count)),
        };
        Self::build(
            frame_count,
            page_size,
            Backing::Resident {
                writer: Mutex::new(()),
                spill: Some(Box::new(spill)),
            },
        )
    }

    fn build(frame_count: usize, page_size: usize, backing: Backing) -> Result<Self, BufferError> {
        if frame_count == 0 {
            return Err(BufferError::EmptyPool);
        }
        if page_size == 0 {
            return Err(BufferError::InvalidPageSize);
        }
        let initial = if backing.spill().is_some() {
            0
        } else {
            page_size
        };
        let frames = (0..frame_count)
            .map(|index| FrameSlot::new(FrameId::new(index), initial))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Self {
            frames,
            translation: TranslationTable::new(),
            backing,
            clock: AtomicUsize::new(0),
            page_size,
            metrics: BufferMetrics::default(),
        })
    }

    pub(super) fn is_resident_only(&self) -> bool {
        matches!(self.backing, Backing::Resident { .. })
    }

    /// Exclude other installers while checking and consuming the frame grant.
    /// A reload consumes its own logical page's existing grant.
    pub(super) fn admit_resident_install(
        &self,
        effects: usize,
    ) -> Result<Option<std::sync::MutexGuard<'_, ()>>, BufferError> {
        let Backing::Resident { writer, .. } = &self.backing else {
            return Ok(None);
        };
        let guard = writer.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => BufferError::ResidentWriterBusy,
            std::sync::TryLockError::Poisoned(_) => BufferError::ResidentWriterPoisoned,
        })?;
        if self.resident_split_pages(effects) > self.resident_free_pages()? {
            return Err(BufferError::NoVictim);
        }
        Ok(Some(guard))
    }

    // Minimum fanout two requires at least 2^(levels-1) leaf frames.
    pub(super) fn resident_level_limit(&self) -> usize {
        self.frames.len().ilog2() as usize + 1
    }

    // Allow one sibling per level and one new root per effect.
    pub(super) fn resident_split_pages(&self, effects: usize) -> usize {
        effects.saturating_mul(self.resident_level_limit() + 1)
    }

    // The spill directory counts logical allocations, including cold pages.
    pub(super) fn try_allocated_pages(&self) -> Option<usize> {
        Some(self.backing.spill()?.pages.try_lock().ok()?.len())
    }

    pub(super) fn resident_free_pages(&self) -> Result<usize, BufferError> {
        let free = if let Some(spill) = self.backing.spill() {
            self.frames.len()
                - spill
                    .pages
                    .lock()
                    .map_err(|_| BufferError::ResidentWriterPoisoned)?
                    .len()
        } else {
            self.frames
                .iter()
                .filter(|slot| slot.meta.state() == FrameState::Free)
                .count()
        };
        Ok(free)
    }

    fn track_change(&self, key: PageKey) -> Result<(), BufferError> {
        if let Some(spill) = self.backing.spill() {
            spill
                .pages
                .lock()
                .map_err(|_| BufferError::ResidentWriterPoisoned)?
                .insert(key, true);
        }
        Ok(())
    }

    // Called only by the exclusive installer. Reset after folding the
    // previous outcome, since replay already performs that exact rewrite.
    pub(super) fn begin_capture(&self) -> Result<usize, BufferError> {
        let spill = self.backing.spill().ok_or(BufferError::NoBackingDevice)?;
        let mut pages = spill
            .pages
            .lock()
            .map_err(|_| BufferError::ResidentWriterPoisoned)?;
        for changed in pages.values_mut() {
            *changed = false;
        }
        Ok(pages.len())
    }

    pub(super) fn capture_keys(&self, keys: &mut Vec<PageKey>) -> Result<usize, BufferError> {
        let spill = self.backing.spill().ok_or(BufferError::NoBackingDevice)?;
        let pages = spill
            .pages
            .lock()
            .map_err(|_| BufferError::ResidentWriterPoisoned)?;
        debug_assert!(keys.is_empty());
        for (&key, &changed) in pages.iter() {
            if changed {
                // Never grow the worklist beyond its preallocated grant.
                if keys.len() == keys.capacity() {
                    return Err(BufferError::NoVictim);
                }
                keys.push(key);
            }
        }
        keys.sort_unstable();
        Ok(pages.len())
    }

    /// Release unpinned payloads without revoking the logical frame grant.
    /// Dirty writeback retains exclusive ownership through detach.
    pub(super) fn trim(&self) -> Result<usize, BufferError> {
        self.backing.spill().ok_or(BufferError::NoBackingDevice)?;
        let mut released = 0;
        for slot in &self.frames {
            if slot.meta.state() != FrameState::Resident {
                continue;
            }
            self.metrics
                .eviction_attempts
                .fetch_add(1, Ordering::Relaxed);
            released += usize::from(self.try_evict(slot)?);
        }
        Ok(released)
    }

    fn try_evict(&self, slot: &FrameSlot) -> Result<bool, BufferError> {
        let result = if slot.meta.is_dirty() {
            self.writeback(slot, WritebackTarget::Evicting)
        } else {
            slot.meta
                .try_begin_evict()
                .map_err(|source| self.frame_transition(slot.id, source))
        };
        match result {
            Ok(()) => {}
            Err(BufferError::FrameTransition {
                source:
                    FrameTransitionError::Pinned
                    | FrameTransitionError::Dirty
                    | FrameTransitionError::Clean
                    | FrameTransitionError::WrongState { .. },
                ..
            }) => {
                self.metrics
                    .eviction_refusals
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }
            Err(error) => return Err(error),
        }
        let spill = self.backing.spill();
        let _claim = spill
            .map(|s| s.claims.lock())
            .transpose()
            .map_err(|_| BufferError::ResidentWriterPoisoned)?;
        if let Err(error) = self.detach_evicted(slot) {
            let _ = slot.meta.abort_evict();
            return Err(error);
        }
        if spill.is_some() {
            *slot.bytes.write().map_err(|_| BufferError::Poisoned {
                frame: slot.id,
                component: "bytes",
            })? = Box::default();
        }
        slot.meta
            .finish_evict()
            .map_err(|e| self.frame_transition(slot.id, e))?;
        self.metrics.evictions.fetch_add(1, Ordering::Relaxed);

        Ok(true)
    }

    /// Return the configured logical page size.
    #[must_use]
    pub const fn page_size(&self) -> usize {
        self.page_size
    }

    /// Pin one logical page, loading it on demand.
    pub fn pin(&self, key: PageKey) -> Result<PageGuard<'_>, BufferError> {
        let mut counted_miss = false;
        loop {
            self.metrics
                .translation_lookups
                .fetch_add(1, Ordering::Relaxed);
            if let Some(reference) = self.translation.get(key)? {
                match self.try_pin_reference(reference)? {
                    PinAttempt::Pinned(pin) => {
                        if !counted_miss {
                            self.metrics.hits.fetch_add(1, Ordering::Relaxed);
                        }
                        return Ok(self.guard_from_pin(key, reference, pin));
                    }
                    PinAttempt::Busy => {
                        self.metrics
                            .translation_retries
                            .fetch_add(1, Ordering::Relaxed);
                        self.metrics.writeback_waits.fetch_add(1, Ordering::Relaxed);
                        std::thread::yield_now();
                        continue;
                    }
                    PinAttempt::Loading => {
                        self.metrics.load_waits.fetch_add(1, Ordering::Relaxed);
                        self.wait_for_load(reference)?;
                        continue;
                    }
                    PinAttempt::Stale => {
                        self.metrics
                            .stale_translations
                            .fetch_add(1, Ordering::Relaxed);
                        self.metrics
                            .translation_retries
                            .fetch_add(1, Ordering::Relaxed);
                        let _ = self.translation.remove_if(key, reference)?;
                        continue;
                    }
                }
            }

            if !counted_miss {
                self.metrics.misses.fetch_add(1, Ordering::Relaxed);
                counted_miss = true;
            } else {
                self.metrics
                    .translation_retries
                    .fetch_add(1, Ordering::Relaxed);
            }

            if let Some(guard) = self.load_miss(key)? {
                return Ok(guard);
            }
        }
    }

    /// Install a newly allocated logical page directly into the buffer.
    ///
    /// Claim Loading ownership before initializing the image, and mark it dirty
    /// before making the frame resident. A concurrent load or creator already
    /// owning the same page causes refusal without reading or discarding a live
    /// image. Logical allocation remains an access-method/object-metadata concern.
    pub(crate) fn create_page(
        &self,
        key: PageKey,
        image: &[u8],
    ) -> Result<PageGuard<'_>, BufferError> {
        self.create_image(key, std::borrow::Cow::Borrowed(image))
    }

    // Replay can transfer a validated image into an empty spillable slot.
    // Live writers borrow bytes and reuse any preallocated slot storage.
    pub(super) fn create_image(
        &self,
        key: PageKey,
        image: std::borrow::Cow<'_, [u8]>,
    ) -> Result<PageGuard<'_>, BufferError> {
        if image.len() != self.page_size {
            return Err(BufferError::PageSizeMismatch {
                expected: self.page_size,
                actual: image.len(),
            });
        }
        self.metrics
            .translation_lookups
            .fetch_add(1, Ordering::Relaxed);
        if self.translation.get(key)?.is_some() {
            return Err(BufferError::PageAlreadyClaimed(key));
        }

        let loading = self
            .reserve_page(key)?
            .ok_or(BufferError::PageAlreadyClaimed(key))?;
        self.initialize_slot(loading.slot, key, image)?;
        self.track_change(key)?;
        let guard = loading.finish(true)?;
        self.metrics.new_pages.fetch_add(1, Ordering::Relaxed);
        Ok(guard)
    }

    /// Materialize one dirty page if it is resident and currently unpinned.
    /// Returns `false` for an absent or already-clean page.
    pub fn flush_page(&self, key: PageKey) -> Result<bool, BufferError> {
        self.metrics
            .translation_lookups
            .fetch_add(1, Ordering::Relaxed);
        let Some(reference) = self.translation.get(key)? else {
            return Ok(false);
        };
        let slot = self.slot(reference.frame())?;
        if slot.meta.incarnation() != Some(reference.incarnation())
            || slot.meta.state() != FrameState::Resident
            || !slot.meta.is_dirty()
        {
            return Ok(false);
        }
        self.writeback(slot, WritebackTarget::Resident)?;
        Ok(true)
    }

    /// Snapshot counters and frame occupancy without a global pool lock.
    pub fn stats(&self) -> Result<BufferStats, BufferError> {
        let mut stats = BufferStats {
            hits: self.metrics.hits.load(Ordering::Relaxed),
            misses: self.metrics.misses.load(Ordering::Relaxed),
            translation_lookups: self.metrics.translation_lookups.load(Ordering::Relaxed),
            translation_retries: self.metrics.translation_retries.load(Ordering::Relaxed),
            stale_translations: self.metrics.stale_translations.load(Ordering::Relaxed),
            writeback_waits: self.metrics.writeback_waits.load(Ordering::Relaxed),
            loads: self.metrics.loads.load(Ordering::Relaxed),
            load_failures: self.metrics.load_failures.load(Ordering::Relaxed),
            new_pages: self.metrics.new_pages.load(Ordering::Relaxed),
            load_waits: self.metrics.load_waits.load(Ordering::Relaxed),
            pins: self.metrics.pins.load(Ordering::Relaxed),
            latch_retries: self.metrics.latch_retries.load(Ordering::Relaxed),
            eviction_attempts: self.metrics.eviction_attempts.load(Ordering::Relaxed),
            eviction_refusals: self.metrics.eviction_refusals.load(Ordering::Relaxed),
            evictions: self.metrics.evictions.load(Ordering::Relaxed),
            writeback_attempts: self.metrics.writeback_attempts.load(Ordering::Relaxed),
            writeback_failures: self.metrics.writeback_failures.load(Ordering::Relaxed),
            writebacks: self.metrics.writebacks.load(Ordering::Relaxed),
            bytes_read: self.metrics.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.metrics.bytes_written.load(Ordering::Relaxed),
            ..BufferStats::default()
        };

        for slot in &self.frames {
            let state = slot.meta.state();
            if state != FrameState::Free {
                stats.occupied_frames += 1;
            }
            if state == FrameState::Resident {
                stats.resident_frames += 1;
            }
            if slot.meta.pin_count() != 0 {
                stats.pinned_frames += 1;
            }
            if slot.meta.is_dirty() {
                stats.dirty_frames += 1;
            }
        }
        stats.translation_entries = self.translation.len()?;
        Ok(stats)
    }

    fn load_miss(&self, key: PageKey) -> Result<Option<PageGuard<'_>>, BufferError> {
        let io = self.backing.io()?;
        let Some(loading) = self.reserve_page(key)? else {
            return Ok(None);
        };
        let slot = loading.slot;
        let read_result = {
            let mut bytes = slot.bytes.write().map_err(|_| BufferError::Poisoned {
                frame: slot.id,
                component: "bytes",
            })?;
            if bytes.is_empty() {
                *bytes = vec![0; self.page_size].into_boxed_slice();
            }
            io.read_page(key, &mut bytes)
        };
        if let Err(source) = read_result {
            self.metrics.load_failures.fetch_add(1, Ordering::Relaxed);
            return Err(BufferError::Io {
                key,
                operation: PageIoOperation::Read,
                source,
            });
        }
        self.metrics.loads.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_read
            .fetch_add(self.page_size as u64, Ordering::Relaxed);

        self.set_page_identity(slot, key)?;
        Ok(Some(loading.finish(false)?))
    }

    fn reserve_page(&self, key: PageKey) -> Result<Option<ReservedLoad<'_>>, BufferError> {
        // Claim and publish together so duplicate misses cannot temporarily
        // consume another page's reserved frame. Never hold this across I/O.
        let _claim = self
            .backing
            .spill()
            .map(|s| s.claims.lock())
            .transpose()
            .map_err(|_| BufferError::ResidentWriterPoisoned)?;
        if self.translation.get(key)?.is_some() {
            return Ok(None);
        }
        let (slot, incarnation) = match self.reserve_for_load() {
            Ok(reserved) => reserved,
            // Another loader may have claimed the last available frame between
            // lookup and reservation. Join its mapping rather than refusing it.
            Err(BufferError::NoVictim) if self.translation.get(key)?.is_some() => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut loading = ReservedLoad {
            pool: self,
            slot,
            key,
            reference: FrameRef::new(slot.id, incarnation),
            owns_mapping: false,
            finished: false,
        };
        match self.translation.publish_if_absent(key, loading.reference)? {
            PublishResult::Published => {
                loading.owns_mapping = true;
                Ok(Some(loading))
            }
            PublishResult::Existing(_) => Ok(None),
        }
    }

    fn wait_for_load(&self, reference: FrameRef) -> Result<(), BufferError> {
        let slot = self.slot(reference.frame())?;
        let (lock, changed) = &slot.load_completion;
        let mut completion = lock.lock().map_err(|_| BufferError::Poisoned {
            frame: slot.id,
            component: "load completion",
        })?;
        while slot.meta.incarnation() == Some(reference.incarnation())
            && slot.meta.state() == FrameState::Loading
        {
            completion = changed
                .wait(completion)
                .map_err(|_| BufferError::Poisoned {
                    frame: slot.id,
                    component: "load completion",
                })?;
        }
        Ok(())
    }

    fn initialize_slot(
        &self,
        slot: &FrameSlot,
        key: PageKey,
        image: std::borrow::Cow<'_, [u8]>,
    ) -> Result<(), BufferError> {
        {
            let mut bytes = slot.bytes.write().map_err(|_| BufferError::Poisoned {
                frame: slot.id,
                component: "bytes",
            })?;
            if bytes.is_empty() {
                *bytes = image.into_owned().into_boxed_slice();
            } else {
                bytes.copy_from_slice(&image);
            }
        }
        self.set_page_identity(slot, key)
    }

    fn set_page_identity(&self, slot: &FrameSlot, key: PageKey) -> Result<(), BufferError> {
        let mut page = slot.page.write().map_err(|_| BufferError::Poisoned {
            frame: slot.id,
            component: "identity",
        })?;
        *page = Some(key);
        Ok(())
    }

    fn guard_from_pin<'a>(
        &'a self,
        key: PageKey,
        reference: FrameRef,
        pin: FramePin<'a>,
    ) -> PageGuard<'a> {
        let slot = &self.frames[reference.frame().index()];
        slot.referenced.store(true, Ordering::Release);
        self.metrics.pins.fetch_add(1, Ordering::Relaxed);
        PageGuard {
            pool: self,
            slot,
            pin,
            key,
            reference,
        }
    }

    fn try_pin_reference<'a>(&'a self, reference: FrameRef) -> Result<PinAttempt<'a>, BufferError> {
        let slot = self.slot(reference.frame())?;
        if slot.meta.incarnation() != Some(reference.incarnation()) {
            return Ok(PinAttempt::Stale);
        }
        if let Some(pin) = slot.meta.try_pin() {
            if pin.incarnation() == reference.incarnation() {
                return Ok(PinAttempt::Pinned(pin));
            }
            drop(pin);
            return Ok(PinAttempt::Stale);
        }

        if slot.meta.incarnation() != Some(reference.incarnation()) {
            return Ok(PinAttempt::Stale);
        }
        match slot.meta.state() {
            FrameState::Writeback | FrameState::Resident => Ok(PinAttempt::Busy),
            FrameState::Loading => Ok(PinAttempt::Loading),
            // A clean eviction may still back out after rechecking dirty.
            FrameState::Evicting => Ok(PinAttempt::Busy),
            FrameState::Free => Ok(PinAttempt::Stale),
        }
    }

    fn reserve_for_load(&self) -> Result<(&FrameSlot, FrameIncarnation), BufferError> {
        let attempts = self.frames.len().saturating_mul(2);
        for _ in 0..attempts {
            let index = self.clock.fetch_add(1, Ordering::Relaxed) % self.frames.len();
            let slot = &self.frames[index];

            match slot.meta.state() {
                FrameState::Free => match slot.meta.begin_load() {
                    Ok(incarnation) => return Ok((slot, incarnation)),
                    Err(_) => continue,
                },
                FrameState::Resident if self.is_resident_only() => continue,
                FrameState::Resident => {
                    self.metrics
                        .eviction_attempts
                        .fetch_add(1, Ordering::Relaxed);
                    if slot.referenced.swap(false, Ordering::AcqRel) {
                        continue;
                    }

                    if !self.try_evict(slot)? {
                        continue;
                    }
                    match slot.meta.begin_load() {
                        Ok(incarnation) => return Ok((slot, incarnation)),
                        Err(FrameTransitionError::WrongState { .. }) => continue,
                        Err(source) => return Err(self.frame_transition(slot.id, source)),
                    }
                }
                FrameState::Loading | FrameState::Writeback | FrameState::Evicting => continue,
            }
        }
        self.metrics
            .eviction_refusals
            .fetch_add(1, Ordering::Relaxed);
        Err(BufferError::NoVictim)
    }

    fn detach_evicted(&self, slot: &FrameSlot) -> Result<(), BufferError> {
        let key = self.page_identity(slot)?;
        let incarnation = slot
            .meta
            .incarnation()
            .ok_or(BufferError::MissingIdentity { frame: slot.id })?;
        let _ = self
            .translation
            .remove_if(key, FrameRef::new(slot.id, incarnation))?;
        let mut page = slot.page.write().map_err(|_| BufferError::Poisoned {
            frame: slot.id,
            component: "identity",
        })?;
        *page = None;
        Ok(())
    }

    fn page_identity(&self, slot: &FrameSlot) -> Result<PageKey, BufferError> {
        let page = slot.page.read().map_err(|_| BufferError::Poisoned {
            frame: slot.id,
            component: "identity",
        })?;
        (*page).ok_or(BufferError::MissingIdentity { frame: slot.id })
    }

    fn writeback(&self, slot: &FrameSlot, target: WritebackTarget) -> Result<(), BufferError> {
        let io = self.backing.io()?;
        self.metrics
            .writeback_attempts
            .fetch_add(1, Ordering::Relaxed);
        slot.meta
            .try_begin_writeback()
            .map_err(|source| self.frame_transition(slot.id, source))?;

        let key = match self.page_identity(slot) {
            Ok(key) => key,
            Err(error) => {
                let _ = slot.meta.abort_writeback();
                return Err(error);
            }
        };
        let result = match slot.bytes.read() {
            Ok(bytes) => io.write_page(key, &bytes),
            Err(_) => {
                let _ = slot.meta.abort_writeback();
                return Err(BufferError::Poisoned {
                    frame: slot.id,
                    component: "bytes",
                });
            }
        };
        if let Err(source) = result {
            self.metrics
                .writeback_failures
                .fetch_add(1, Ordering::Relaxed);
            let _ = slot.meta.abort_writeback();
            return Err(BufferError::Io {
                key,
                operation: PageIoOperation::Write,
                source,
            });
        }

        let transition = match target {
            WritebackTarget::Resident => slot.meta.finish_writeback(),
            WritebackTarget::Evicting => slot.meta.finish_writeback_for_evict(),
        };
        transition.map_err(|source| self.frame_transition(slot.id, source))?;
        self.metrics.writebacks.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_written
            .fetch_add(self.page_size as u64, Ordering::Relaxed);
        Ok(())
    }

    fn abort_loading(&self, slot: &FrameSlot) {
        if let Ok(mut page) = slot.page.write() {
            *page = None;
        }
        let _ = slot.meta.abort_load();
    }

    fn slot(&self, frame: FrameId) -> Result<&FrameSlot, BufferError> {
        self.frames
            .get(frame.index())
            .ok_or(BufferError::FrameOutOfRange(frame))
    }

    fn frame_transition(&self, frame: FrameId, source: FrameTransitionError) -> BufferError {
        BufferError::FrameTransition { frame, source }
    }
}

/// Own a reserved frame and, once claimed, its logical-page load. Cleanup runs
/// before waking joiners, including when the I/O implementation unwinds.
struct ReservedLoad<'a> {
    pool: &'a BufferPool,
    slot: &'a FrameSlot,
    key: PageKey,
    reference: FrameRef,
    owns_mapping: bool,
    finished: bool,
}

impl<'a> ReservedLoad<'a> {
    fn finish(mut self, dirty: bool) -> Result<PageGuard<'a>, BufferError> {
        let (lock, changed) = &self.slot.load_completion;
        let _completion = lock.lock().map_err(|_| BufferError::Poisoned {
            frame: self.slot.id,
            component: "load completion",
        })?;
        let pin = if dirty {
            self.slot.meta.finish_new_page_pinned()
        } else {
            self.slot.meta.finish_load_pinned()
        }
        .map_err(|source| self.pool.frame_transition(self.slot.id, source))?;
        self.finished = true;
        changed.notify_all();
        Ok(self.pool.guard_from_pin(self.key, self.reference, pin))
    }
}

impl Drop for ReservedLoad<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let (lock, changed) = &self.slot.load_completion;
        let _completion = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.owns_mapping {
            // A poisoned shard already refuses subsequent translation access.
            // Conditional removal cannot retire a newer incarnation's claim.
            let _ = self.pool.translation.remove_if(self.key, self.reference);
        }
        self.pool.abort_loading(self.slot);
        changed.notify_all();
    }
}

/// RAII pin of one logical page and exact frame incarnation.
pub struct PageGuard<'a> {
    pool: &'a BufferPool,
    slot: &'a FrameSlot,
    pin: FramePin<'a>,
    key: PageKey,
    reference: FrameRef,
}

impl PageGuard<'_> {
    /// Logical page protected by this guard.
    #[must_use]
    pub const fn page_key(&self) -> PageKey {
        self.key
    }

    /// Process-local frame incarnation protected by this guard.
    #[must_use]
    pub const fn frame_ref(&self) -> FrameRef {
        self.reference
    }

    /// Acquire a shared frame-local byte latch.
    pub fn read(&self) -> Result<RwLockReadGuard<'_, Box<[u8]>>, BufferError> {
        self.slot.bytes.read().map_err(|_| BufferError::Poisoned {
            frame: self.slot.id,
            component: "bytes",
        })
    }

    /// Acquire exclusive byte access and mark the page dirty.
    ///
    /// Writer contention is resolved at the guard boundary rather than exposed
    /// to every access method. Claim the optimistic writer version before the
    /// byte lock so a second writer waits here; the resulting guard still drops
    /// the byte lock before publishing the next even version.
    pub fn write(&self) -> Result<PageWriteGuard<'_>, BufferError> {
        let latch = loop {
            match self.pin.try_write() {
                Ok(latch) => break latch,
                Err(FrameTransitionError::WriteBusy) => {
                    self.pool
                        .metrics
                        .latch_retries
                        .fetch_add(1, Ordering::Relaxed);
                    std::thread::yield_now();
                }
                Err(source) => {
                    self.pool
                        .metrics
                        .latch_retries
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(self.pool.frame_transition(self.slot.id, source));
                }
            }
        };
        let data = match self.slot.bytes.write() {
            Ok(data) => data,
            Err(_) => {
                drop(latch);
                return Err(BufferError::Poisoned {
                    frame: self.slot.id,
                    component: "bytes",
                });
            }
        };
        self.pool.track_change(self.key)?;
        Ok(PageWriteGuard {
            data,
            _latch: latch,
        })
    }
}

/// Exclusive mutable view of one pinned page.
pub struct PageWriteGuard<'a> {
    // Release the byte lock before publishing the next stable even version.
    // This ordering matters once optimistic lock-free reads are introduced.
    data: RwLockWriteGuard<'a, Box<[u8]>>,
    _latch: FrameWriteLatch<'a>,
}

impl Deref for PageWriteGuard<'_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.data.as_ref()
    }
}

impl DerefMut for PageWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.data.as_mut()
    }
}

#[cfg(test)]
mod tests;
