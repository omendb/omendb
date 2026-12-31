//! Best-effort inspection of the same grants and pins used by admission.

use super::*;

/// Reader handles share a lease at each visible cut. A reader retains
/// the epoch's read state, not just the versions it has visited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResidentReaders {
    pub handles: usize,
    pub distinct_cuts: usize,
    /// `None` when no handles were observed.
    pub oldest: Option<CommitSeq>,
}

/// Logical storage retained in one epoch. File lengths include headers,
/// not reserved growth, filesystem allocation, spill or checkpoint images.
#[derive(Debug, Clone, Copy)]
pub struct ResidentEpochUsage {
    pub epoch: u64,
    pub visible: CommitSeq,
    /// Tree and immutable value pages, including evicted pages.
    pub allocated_pages: Option<usize>,
    /// Retired views hold no WAL and report `None` here.
    pub wal_bytes: Option<u64>,
    pub undo_bytes: Option<u64>,
    /// Synced history can include staged work not yet named by the WAL.
    pub durable_undo_records: u64,
    pub readers: Option<ResidentReaders>,
}

/// Grants observed while the installer mutex was available.
#[derive(Debug, Clone, Copy)]
pub struct ResidentWriterUsage {
    /// Aborts consume an installation too. Only rotation resets this grant.
    pub remaining_installations: u64,
    /// Entries in the pending owner-resolution worklist.
    pub cleanup_pages: usize,
    /// The writer holds a spare manifest for one ordinary checkpoint attempt.
    pub checkpoint_reserved: bool,
}

/// Independent samples, not a consistent snapshot or an admission promise.
/// A contended or poisoned component reports `None` rather than zero.
#[derive(Debug, Clone, Copy)]
pub struct ResidentPressure {
    pub limits: ResidentLimits,
    pub page_limit: usize,
    pub preparation_limit: usize,
    pub preparations: usize,
    pub parked_waiters: Option<usize>,
    pub fenced: bool,
    pub writer: Option<ResidentWriterUsage>,
    /// Current WAL bytes since the confirmed replay floor. Excludes future
    /// grants and unwritten outcomes. Only the current epoch incurs this debt.
    pub pinned_wal_bytes: Option<u64>,
    pub current: ResidentEpochUsage,
    /// A live retired epoch blocks another handoff. `None` means no such pin.
    pub retired: Option<ResidentEpochUsage>,
}

impl ResidentDatabase {
    /// Inspect pressure without joining a write group, waiting for locks,
    /// reading files or registering a snapshot. The result holds no pins.
    #[must_use]
    pub fn pressure(&self) -> ResidentPressure {
        let core = &self.core;
        let writer = core.writer_usage();
        let parked_waiters = core.waits.parked.try_lock().ok().map(|count| *count);
        // As in admission, read the floor first. A concurrent checkpoint
        // may release some of the sampled debt, but cannot move it backwards.
        let floor = core.replay_floor.load(Ordering::Acquire);
        let current = core.usage(core.wal.segment().try_resident_end());
        ResidentPressure {
            limits: core.limits,
            page_limit: FRAMES,
            preparation_limit: PREPARATION_SLOTS,
            preparations: self.preparing.load(Ordering::Acquire),
            parked_waiters,
            fenced: core.admission.ensure_read_admission().is_err(),
            writer,
            pinned_wal_bytes: current.wal_bytes.and_then(|end| end.checked_sub(floor)),
            current,
            retired: self.retired.upgrade().map(|old| old.usage(None)),
        }
    }
}

impl Core {
    fn writer_usage(&self) -> Option<ResidentWriterUsage> {
        // Serialize the *sample* with checkpoint_file's writer probe.
        // Never wait for the writer: it can itself need the window.
        let _window = self.window.try_lock().ok()?;
        let writer = self.writer.try_lock().ok()?;
        Some(ResidentWriterUsage {
            remaining_installations: writer.epoch_limit - writer.last_owner,
            cleanup_pages: writer.changed.len(),
            checkpoint_reserved: writer.checkpoint_reserve.is_some(),
        })
    }
}

impl ReadEpoch {
    fn usage(&self, wal_bytes: Option<u64>) -> ResidentEpochUsage {
        ResidentEpochUsage {
            epoch: self.id,
            visible: self.frontier.snapshot(),
            allocated_pages: self.buffer.try_allocated_pages(),
            wal_bytes,
            undo_bytes: self.undo.try_end(),
            durable_undo_records: self.undo.durable_version().map_or(0, VersionId::get),
            readers: self.reader_usage(),
        }
    }

    fn reader_usage(&self) -> Option<ResidentReaders> {
        let slots = self.leases.try_lock().ok()?;
        let mut readers = ResidentReaders {
            handles: 0,
            distinct_cuts: 0,
            oldest: None,
        };
        for (offset, slot) in slots.iter().enumerate() {
            // Do not upgrade the lease: sampling must not keep a cut alive
            // for pruning or register an extra reader at the oldest cut.
            let handles = slot.strong_count();
            if handles != 0 {
                readers.handles += handles;
                readers.distinct_cuts += 1;
                readers
                    .oldest
                    .get_or_insert_with(|| CommitSeq::new(self.open_cut.get() + offset as u64));
            }
        }
        Some(readers)
    }
}
