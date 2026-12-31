//! Append-only complete before-image storage for vNext MVCC.
//!
//! The transaction WAL remains the authority for commit outcome and ordering.
//! This store owns logical undo records referenced by `MvccRecord::undo_head`.
//! A future page materializer must not persist a current record that depends on
//! an undo version until both the transaction WAL and this store's durability
//! frontier cover the dependency.
//!
//! Every undo file starts with a mandatory 32-byte container header that binds
//! its frame region to one store incarnation. Recovery validates that header
//! before trusting or truncating anything, truncates only an incomplete final
//! frame, and fails closed on complete corruption. Retained undo links must
//! point strictly backwards.

use super::store::{ComponentLease, decode_epoch_header, encode_epoch_header};
use super::{
    CommitSeq, MvccCodecError, MvccRecord, RecordOwner, StoreComponent, StoreDirectory, StoreError,
    StoreIncarnation, VersionId,
};
use durable_fs::{SyncClass, fsync_dir_chain, sync_file_all, sync_file_data};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const FRAME_MAGIC: [u8; 4] = *b"OMU1";
const FRAME_VERSION: u8 = 2;
const HEADER_CHECKSUM_OFFSET: usize = 20;
const FRAME_HEADER_SIZE: usize = 24;
const FRAME_CHECKSUM_SIZE: usize = 4;
const MAX_UNDO_RECORD_BYTES: usize = 16 * 1024 * 1024;
const BATCH_BYTES: u64 = 64 * 1024;

/// Magic of the mandatory 32-byte undo container header.
pub(super) const UNDO_HEADER_MAGIC: [u8; 4] = *b"OMUA";
/// Fixed size of the mandatory undo container header.
pub(super) const UNDO_HEADER_BYTES: usize = 32;

// Index the boundary after each complete frame. The preceding boundary
// supplies both the start offset and the digest input for an isolated read.
#[derive(Clone, Copy)]
struct UndoFrame {
    end: u64,
    digest: UndoDigest,
}

fn boundary(prefix: &[UndoFrame]) -> UndoFrame {
    prefix.last().copied().unwrap_or(UndoFrame {
        end: UNDO_HEADER_BYTES as u64,
        digest: UndoDigest::default(),
    })
}

/// Fixed-format callers may impose a tighter recovery envelope than the
/// generic undo codec. Include the largest possible unreferenced final batch.
#[derive(Clone, Copy)]
pub(super) struct UndoLimits {
    pub records: usize,
    pub payload: usize,
}

/// Exact frame bytes to append after creating the successor header.
pub(super) fn prefix_frame_bytes(records: &[MvccRecord]) -> Result<u64, UndoStoreError> {
    let mut bytes = 0u64;
    for record in records {
        bytes += (FRAME_HEADER_SIZE + record.to_bytes()?.len() + FRAME_CHECKSUM_SIZE) as u64;
    }
    Ok(bytes)
}

impl UndoLimits {
    pub const fn bytes(self) -> u64 {
        UNDO_HEADER_BYTES as u64 + self.frame_bytes()
    }

    pub const fn frame_bytes(self) -> u64 {
        (self.records * (FRAME_HEADER_SIZE + self.payload + FRAME_CHECKSUM_SIZE)) as u64
    }
}

// The running digest and decoded record come from the same validated
// bytes. Prefix visits recalculate it from disk, not from the index.
pub(super) type Visitor<'a> =
    dyn FnMut(VersionId, UndoDigest, &MvccRecord) -> Result<(), UndoStoreError> + 'a;

// A resident epoch starts with an empty prefix. Each step binds one
// complete payload in VersionId order, independently of the frame CRC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct UndoDigest(pub(super) [u8; 32]);

impl UndoDigest {
    fn extend(&mut self, payload: &[u8]) {
        use sha2::{Digest, Sha256};
        self.0 = Sha256::new_with_prefix(self.0)
            .chain_update(payload)
            .finalize()
            .into();
    }
}

struct UndoState {
    file: File,
    index: Vec<UndoFrame>,
    // Only live resident appends need routing metadata. No snapshot can
    // predate open or a repacked seed. Never copy values into this index.
    links: Option<Vec<(CommitSeq, Option<VersionId>)>>,
}

impl UndoState {
    // Links come only from validated appends with decreasing IDs.
    fn older(&self, index: usize, cut: CommitSeq) -> Option<VersionId> {
        let links = self.links.as_ref()?;
        let base = self.index.len() - links.len();
        let &(commit, previous) = links.get(index.checked_sub(base)?)?;
        previous.filter(|_| commit > cut)
    }

    fn read_extent(&mut self, start: u64, end: u64) -> Result<Vec<u8>, UndoStoreError> {
        #[cfg(test)]
        INDEXED_READS.set(INDEXED_READS.get() + 1);
        let mut bytes = vec![0; (end - start) as usize];
        self.file
            .seek(SeekFrom::Start(start))
            .and_then(|_| self.file.read_exact(&mut bytes))
            .map_err(|source| UndoStoreError::Io {
                operation: UndoIoOperation::Read,
                source,
            })?;
        Ok(bytes)
    }
}

/// Append-only complete before-image store used by the vNext MVCC layer.
///
/// Appends and durability barriers are serialized only at this file boundary.
/// A failed append or sync fences further mutation until reopen because the
/// physical outcome may be uncertain. Indexed reads remain available while
/// fenced because a partial failed append is never published into the index.
pub struct UndoStore {
    store: StoreIncarnation,
    sync_class: SyncClass,
    state: Mutex<UndoState>,
    durable_version: AtomicU64,
    fenced: AtomicBool,
    #[cfg(test)]
    pub(super) reservation_ceiling: AtomicU64,
    /// Declared last so the file handle closes before the component claim and
    /// the directory ownership are released.
    _lease: Arc<ComponentLease>,
}

// Exclusive recovery may inspect the complete prefix but must not repair
// the original file until WAL replay has checked the caller's lower bound.
pub(super) struct ScannedUndo {
    undo: UndoStore,
    torn: bool,
}

impl std::borrow::Borrow<UndoStore> for ScannedUndo {
    fn borrow(&self) -> &UndoStore {
        &self.undo
    }
}

impl ScannedUndo {
    pub(super) fn finish(mut self) -> Result<UndoStore, UndoStoreError> {
        if self.torn {
            let state = self
                .undo
                .state
                .get_mut()
                .map_err(|_| UndoStoreError::Poisoned)?;
            repair_tail(
                &state.file,
                boundary(&state.index).end,
                self.undo.sync_class,
            )?;
        }
        Ok(self.undo)
    }
}

pub(super) fn epoch_path(dir: &std::path::Path, epoch: u32) -> std::path::PathBuf {
    if epoch == 0 {
        dir.join(super::store::UNDO_FILE_NAME)
    } else {
        dir.join(format!("undo-{epoch:08x}.log"))
    }
}

impl UndoStore {
    /// Create a new undo container bound to an owned store.
    ///
    /// The mandatory header is written and synchronized before this returns.
    /// An existing undo file is never adopted.
    pub fn create(store: &StoreDirectory, sync_class: SyncClass) -> Result<Self, UndoStoreError> {
        Self::create_epoch(Arc::new(store.claim(StoreComponent::Undo)?), sync_class, 0)
    }

    // Share one exclusive component claim across distinct epoch files.
    pub(super) fn successor(&self, epoch: u32) -> Result<Self, UndoStoreError> {
        Self::create_epoch(self._lease.clone(), self.sync_class, epoch)
    }

    fn create_epoch(
        lease: Arc<ComponentLease>,
        sync_class: SyncClass,
        epoch: u32,
    ) -> Result<Self, UndoStoreError> {
        let incarnation = lease.incarnation();
        let path = epoch_path(lease.directory(), epoch);
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|source| UndoStoreError::Io {
                operation: UndoIoOperation::Open,
                source,
            })?;
        let header = encode_epoch_header(UNDO_HEADER_MAGIC, incarnation, epoch);
        file.write_all(&header)
            .and_then(|()| sync_file_all(&file, sync_class))
            .and_then(|()| fsync_dir_chain(lease.directory()))
            .map_err(|source| UndoStoreError::Io {
                operation: UndoIoOperation::Open,
                source,
            })?;
        file.seek(SeekFrom::Start(UNDO_HEADER_BYTES as u64))
            .map_err(|source| UndoStoreError::Io {
                operation: UndoIoOperation::Open,
                source,
            })?;
        Ok(Self {
            store: incarnation,
            sync_class,
            state: Mutex::new(UndoState {
                file,
                index: Vec::new(),
                links: None,
            }),
            durable_version: AtomicU64::new(0),
            fenced: AtomicBool::new(false),
            #[cfg(test)]
            reservation_ceiling: AtomicU64::new(u64::MAX),
            _lease: lease,
        })
    }

    /// Open an existing undo container and repair an incomplete final frame.
    ///
    /// The mandatory header is validated before scanning or truncating any
    /// frame. A missing file is never created and a foreign incarnation fails
    /// closed. Existing complete frames and their directory entries are
    /// synchronized before returning. The scan builds the version index with
    /// 64 KiB of read-ahead and decodes one frame at a time.
    pub fn open(store: &StoreDirectory, sync_class: SyncClass) -> Result<Self, UndoStoreError> {
        Self::scan_epoch(store, sync_class, None, 0, &mut |_, _, _| Ok(()))?.finish()
    }

    pub(super) fn scan_epoch(
        store: &StoreDirectory,
        sync_class: SyncClass,
        limits: Option<UndoLimits>,
        epoch: u32,
        visit: &mut Visitor<'_>,
    ) -> Result<ScannedUndo, UndoStoreError> {
        let lease = Arc::new(store.claim(StoreComponent::Undo)?);
        let incarnation = lease.incarnation();
        let path = epoch_path(lease.directory(), epoch);
        if !path.is_file() {
            return Err(UndoStoreError::Io {
                operation: UndoIoOperation::Open,
                source: io::Error::new(io::ErrorKind::NotFound, "undo store file is missing"),
            });
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(open_error)?;

        // Validate the complete fixed header, including the incarnation, before
        // scanning or truncating a single frame. A file shorter than the header
        // is corruption, not an empty store.
        let mut header = Vec::new();
        (&mut file)
            .take(UNDO_HEADER_BYTES as u64)
            .read_to_end(&mut header)
            .map_err(open_error)?;
        let decoded = decode_epoch_header(&header, UNDO_HEADER_MAGIC, &path, epoch)?;
        if decoded != incarnation {
            return Err(StoreError::ForeignIncarnation {
                path,
                expected: incarnation,
                actual: decoded,
            }
            .into());
        }

        let length = file.metadata().map_err(open_error)?.len();
        let index = scan_frames(&mut file, length, limits, visit)?;
        let end = boundary(&index).end;
        let torn = end < length;
        // Replay borrows the store's durable watermark before it can
        // authorize truncation. Stabilize the scanned prefix first.
        sync_file_all(&file, sync_class).map_err(open_error)?;
        file.seek(SeekFrom::Start(end)).map_err(open_error)?;
        let durable = u64::try_from(index.len()).map_err(|_| UndoStoreError::VersionIdExhausted)?;

        let undo = Self {
            store: incarnation,
            sync_class,
            state: Mutex::new(UndoState {
                file,
                index,
                links: None,
            }),
            durable_version: AtomicU64::new(durable),
            fenced: AtomicBool::new(false),
            #[cfg(test)]
            reservation_ceiling: AtomicU64::new(u64::MAX),
            _lease: lease,
        };
        Ok(ScannedUndo { undo, torn })
    }

    #[cfg(target_os = "macos")]
    pub(super) fn try_with_retired_file(&self, visit: impl FnOnce(&File)) {
        if let Ok(state) = self.state.try_lock() {
            visit(&state.file);
        }
    }

    /// Charge only future frames beyond the validated, trimmed prefix.
    pub(super) fn reserve_resident(&self, future: UndoLimits) -> io::Result<()> {
        self.reserve_frames(future.records, future.frame_bytes())?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("undo state poisoned"))?;
        state
            .links
            .get_or_insert_with(Vec::new)
            .try_reserve_exact(future.records)
            .map_err(io::Error::other)
    }

    pub(super) fn reserve_frames(&self, additional: usize, append: u64) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("undo state poisoned"))?;
        let bytes = boundary(&state.index)
            .end
            .checked_add(append)
            .ok_or(io::ErrorKind::StorageFull)?;
        #[cfg(test)]
        if bytes > self.reservation_ceiling.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        state
            .index
            .try_reserve_exact(additional)
            .map_err(io::Error::other)?;
        if !crate::space::reserve_file(&state.file, bytes)? {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(())
    }

    /// Store incarnation bound to this handle.
    #[must_use]
    pub const fn store(&self) -> StoreIncarnation {
        self.store
    }

    /// Append one complete logical before-image and return its stable ID.
    ///
    /// Encoding, size and predecessor validation happen before file I/O. Once
    /// file I/O has started, any error fences the store until reopen.
    pub fn append(&self, record: &MvccRecord) -> Result<VersionId, UndoStoreError> {
        let payload = record.to_bytes()?;
        if payload.len() > MAX_UNDO_RECORD_BYTES {
            return Err(UndoStoreError::RecordTooLarge);
        }

        let mut state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
        self.ensure_open()?;
        let next = state
            .index
            .len()
            .checked_add(1)
            .ok_or(UndoStoreError::VersionIdExhausted)?;
        let raw_id = u64::try_from(next).map_err(|_| UndoStoreError::VersionIdExhausted)?;
        if raw_id == 0 {
            return Err(UndoStoreError::VersionIdExhausted);
        }
        let id = VersionId::new(raw_id);
        validate_predecessor(record, id)?;
        let frame = encode_frame(id, &payload)?;
        let frame_length =
            u64::try_from(frame.len()).map_err(|_| UndoStoreError::RecordTooLarge)?;
        let UndoFrame {
            end: offset,
            mut digest,
        } = boundary(&state.index);
        let end_offset = offset
            .checked_add(frame_length)
            .ok_or(UndoStoreError::FileOffsetExhausted)?;

        state
            .file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| state.file.write_all(&frame))
            .map_err(|source| {
                self.fenced.store(true, Ordering::Release);
                UndoStoreError::Io {
                    operation: UndoIoOperation::Append,
                    source,
                }
            })?;
        digest.extend(&payload);
        state.index.push(UndoFrame {
            end: end_offset,
            digest,
        });
        if let Some(links) = &mut state.links {
            if let RecordOwner::Frozen(commit) = record.owner() {
                links.push((commit, record.undo_head()));
            } else {
                // The fast path only covers a contiguous frozen suffix.
                links.clear();
            }
        }
        Ok(id)
    }

    // A live checkpoint must recheck the actual file, not a cached digest.
    // Copy contiguous frames in bounded batches, then release the file lock
    // before decoding, visiting external dependencies or reading more bytes.
    // The selected prefix is immutable even while a writer appends to it.
    pub(super) fn visit_prefix(
        &self,
        through: u64,
        visit: &mut Visitor<'_>,
    ) -> Result<(), UndoStoreError> {
        if through > self.durable_version.load(Ordering::Acquire) {
            return Err(UndoStoreError::MissingVersion(VersionId::new(through)));
        }
        let through = usize::try_from(through).map_err(|_| UndoStoreError::VersionIdExhausted)?;
        let mut start = 0;
        let mut bytes = Vec::new();
        let mut lengths = Vec::new();
        let mut digest = UndoDigest::default();
        while start < through {
            lengths.clear();
            {
                let mut state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
                let frames = &state.index[start..through];
                let offset = boundary(&state.index[..start]).end;
                let mut size = 0;
                for frame in frames {
                    let bytes = frame.end - offset;
                    if bytes > BATCH_BYTES {
                        break;
                    }
                    lengths.push(bytes as usize - size);
                    size = bytes as usize;
                }
                if size == 0 {
                    return Err(UndoStoreError::RecordTooLarge);
                }
                bytes.resize(size, 0);
                state
                    .file
                    .seek(SeekFrom::Start(offset))
                    .and_then(|_| state.file.read_exact(&mut bytes))
                    .map_err(|source| UndoStoreError::Io {
                        operation: UndoIoOperation::Read,
                        source,
                    })?;
            }
            let mut rest = bytes.as_slice();
            for &len in &lengths {
                let (frame, next) = rest.split_at(len);
                start += 1;
                visit_frame(frame, VersionId::new(start as u64), &mut digest, visit)?;
                rest = next;
            }
        }
        Ok(())
    }

    /// Read and revalidate one complete before-image by ID.
    pub fn get(&self, id: VersionId) -> Result<MvccRecord, UndoStoreError> {
        self.read_indexed(id).map(|(record, _)| record)
    }

    pub(super) fn read_indexed(
        &self,
        id: VersionId,
    ) -> Result<(MvccRecord, UndoDigest), UndoStoreError> {
        self.read_frame(id, None)
    }

    pub(super) fn get_at(
        &self,
        id: VersionId,
        cut: CommitSeq,
    ) -> Result<MvccRecord, UndoStoreError> {
        self.read_frame(id, Some(cut)).map(|(record, _)| record)
    }

    fn read_frame(
        &self,
        id: VersionId,
        cut: Option<CommitSeq>,
    ) -> Result<(MvccRecord, UndoDigest), UndoStoreError> {
        let mut state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
        let mut id = id;
        let mut index = version_index(id)?;
        if let Some(cut) = cut {
            while let Some(older) = state.older(index, cut) {
                id = older;
                index = version_index(id)?;
            }
        }
        let frame = *state
            .index
            .get(index)
            .ok_or(UndoStoreError::MissingVersion(id))?;
        let previous = boundary(&state.index[..index]);
        let bytes = state.read_extent(previous.end, frame.end)?;
        drop(state);
        let record = verify_indexed(&bytes, id, previous, frame)?;
        Ok((record, frame.digest))
    }

    // Pruning must verify even the versions it will bypass. Read only
    // adjacent frames on this chain, stopping at the cut or a gap. The
    // iterator validates them newest first without holding the file lock.
    pub(super) fn predecessor_run(
        &self,
        id: VersionId,
        cut: CommitSeq,
    ) -> Result<impl Iterator<Item = Result<MvccRecord, UndoStoreError>>, UndoStoreError> {
        let last = version_index(id)?;
        let mut state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
        let newest = *state
            .index
            .get(last)
            .ok_or(UndoStoreError::MissingVersion(id))?;
        let mut first = last;
        // Version IDs are one-based: the preceding frame's ID is first.
        while first > 0 && state.older(first, cut) == Some(VersionId::new(first as u64)) {
            if newest.end - boundary(&state.index[..first - 1]).end > BATCH_BYTES {
                break;
            }
            first -= 1;
        }
        let base = boundary(&state.index[..first]);
        // No separate metadata allocation for the common one-frame run.
        let frames = state.index[first..last].to_vec();
        let bytes = state.read_extent(base.end, newest.end)?;
        drop(state);
        Ok((0..=frames.len()).rev().map(move |i| {
            let previous = if i == 0 { base } else { frames[i - 1] };
            let frame = frames.get(i).copied().unwrap_or(newest);
            let start = (previous.end - base.end) as usize;
            let end = (frame.end - base.end) as usize;
            let id = VersionId::new((first + i + 1) as u64);
            verify_indexed(&bytes[start..end], id, previous, frame)
        }))
    }

    /// Make every currently appended undo record durable.
    ///
    /// The requested ID must already exist. Because append and sync share the
    /// same file-operation mutex, one successful barrier covers all records that
    /// were appended before the barrier, so the durable frontier advances to the
    /// latest indexed version rather than merely the requested ID.
    pub fn sync_through(&self, id: VersionId) -> Result<VersionId, UndoStoreError> {
        let requested = version_index(id)?;
        let state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
        self.ensure_open()?;
        if requested >= state.index.len() {
            return Err(UndoStoreError::MissingVersion(id));
        }

        let current = self.durable_version.load(Ordering::Acquire);
        if id.get() <= current {
            return Ok(VersionId::new(current));
        }

        sync_file_data(&state.file, self.sync_class).map_err(|source| {
            self.fenced.store(true, Ordering::Release);
            UndoStoreError::Io {
                operation: UndoIoOperation::Sync,
                source,
            }
        })?;
        let latest =
            u64::try_from(state.index.len()).map_err(|_| UndoStoreError::VersionIdExhausted)?;
        self.durable_version.store(latest, Ordering::Release);
        Ok(VersionId::new(latest))
    }

    /// Exclusive startup only. A resident decision covers a dense prefix;
    /// no image, external reader or other writer can reference the remainder.
    /// This is not a general undo GC operation.
    pub(super) fn trim_resident_tail(
        &mut self,
        retained: u64,
        digest: UndoDigest,
    ) -> Result<(), UndoStoreError> {
        let state = self.state.get_mut().map_err(|_| UndoStoreError::Poisoned)?;
        let count = usize::try_from(retained).map_err(|_| UndoStoreError::VersionIdExhausted)?;
        if count > state.index.len() {
            return Err(UndoStoreError::Corruption("missing resident before-images"));
        }
        let retained_frame = boundary(&state.index[..count]);
        if retained_frame.digest != digest {
            return Err(UndoStoreError::Corruption(
                "resident undo cut disagrees with index",
            ));
        }
        if count < state.index.len() {
            let end = retained_frame.end;
            state
                .file
                .set_len(end)
                .and_then(|()| sync_file_all(&state.file, self.sync_class))
                .map_err(|source| UndoStoreError::Io {
                    operation: UndoIoOperation::Repair,
                    source,
                })?;
            state.index.truncate(count);
            state.links = None;
            self.durable_version.store(retained, Ordering::Release);
        }
        Ok(())
    }

    // Capture before another group member can append. Do not certify an
    // unsynced tail or derive the writer's proof by rereading the file.
    pub(super) fn resident_prefix(&self) -> Result<(u64, UndoDigest), UndoStoreError> {
        let state = self.state.lock().map_err(|_| UndoStoreError::Poisoned)?;
        let through = self.durable_version.load(Ordering::Acquire);
        if through != state.index.len() as u64 {
            return Err(UndoStoreError::Corruption(
                "unconfirmed resident undo prefix",
            ));
        }
        Ok((through, boundary(&state.index).digest))
    }

    pub(super) fn try_end(&self) -> Option<u64> {
        let state = self.state.try_lock().ok()?;
        Some(boundary(&state.index).end)
    }

    /// Highest undo version confirmed durable by this open handle.
    #[must_use]
    pub fn durable_version(&self) -> Option<VersionId> {
        let raw = self.durable_version.load(Ordering::Acquire);
        (raw != 0).then_some(VersionId::new(raw))
    }

    /// Whether an uncertain append/sync outcome has fenced further mutation.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    fn ensure_open(&self) -> Result<(), UndoStoreError> {
        if self.is_fenced() {
            Err(UndoStoreError::Fenced)
        } else {
            Ok(())
        }
    }
}

/// File operation associated with an undo-store I/O failure.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum UndoIoOperation {
    /// Opening or creating the store.
    Open,
    /// Appending one complete frame.
    Append,
    /// Reading an indexed frame.
    Read,
    /// Synchronizing the durability frontier.
    Sync,
    /// Truncating and synchronizing an incomplete or unreachable tail during recovery.
    Repair,
}

/// Failure from the append-only vNext undo store.
#[derive(Debug, thiserror::Error)]
pub enum UndoStoreError {
    /// Further mutation is blocked until recovery/reopen.
    #[error("vNext undo store is fenced until recovery/reopen")]
    Fenced,
    /// Version zero is reserved for “no undo head”.
    #[error("undo version ID zero is reserved")]
    ReservedVersion,
    /// The requested version does not exist in this store.
    #[error("undo version {0:?} is not present")]
    MissingVersion(VersionId),
    /// A before-image must link only to an already appended, nonzero version.
    #[error("undo version {version:?} has invalid predecessor {previous:?}")]
    InvalidPredecessor {
        /// Version containing the link.
        version: VersionId,
        /// Reserved, self-referential or forward link.
        previous: VersionId,
    },
    /// The logical version ID domain has been exhausted.
    #[error("undo version ID space is exhausted")]
    VersionIdExhausted,
    /// The physical file-offset domain has been exhausted.
    #[error("undo file offset space is exhausted")]
    FileOffsetExhausted,
    /// The encoded before-image exceeds the retained frame bound.
    #[error("undo record exceeds the retained frame size bound")]
    RecordTooLarge,
    /// A complete retained frame is invalid and recovery must fail closed.
    #[error("undo store is corrupt: {0}")]
    Corruption(&'static str),
    /// Store ownership or binding failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The embedded MVCC envelope is invalid.
    #[error(transparent)]
    Codec(#[from] MvccCodecError),
    /// The store's file-operation mutex was poisoned.
    #[error("undo store operation lock is poisoned")]
    Poisoned,
    /// A filesystem operation failed.
    #[error("undo store {operation:?} failed: {source}")]
    Io {
        /// Operation that failed.
        operation: UndoIoOperation,
        /// Underlying filesystem error.
        #[source]
        source: io::Error,
    },
}

fn version_index(id: VersionId) -> Result<usize, UndoStoreError> {
    let raw = id.get();
    if raw == 0 {
        return Err(UndoStoreError::ReservedVersion);
    }
    usize::try_from(raw - 1).map_err(|_| UndoStoreError::MissingVersion(id))
}

fn validate_predecessor(record: &MvccRecord, version: VersionId) -> Result<(), UndoStoreError> {
    if let Some(previous) = record
        .undo_head()
        .filter(|previous| previous.get() == 0 || previous.get() >= version.get())
    {
        return Err(UndoStoreError::InvalidPredecessor { version, previous });
    }
    Ok(())
}

fn encode_frame(id: VersionId, payload: &[u8]) -> Result<Vec<u8>, UndoStoreError> {
    if payload.len() > MAX_UNDO_RECORD_BYTES {
        return Err(UndoStoreError::RecordTooLarge);
    }
    let payload_len = u32::try_from(payload.len()).map_err(|_| UndoStoreError::RecordTooLarge)?;
    let capacity = FRAME_HEADER_SIZE
        .checked_add(payload.len())
        .and_then(|length| length.checked_add(FRAME_CHECKSUM_SIZE))
        .ok_or(UndoStoreError::RecordTooLarge)?;
    let mut frame = Vec::with_capacity(capacity);
    frame.extend_from_slice(&FRAME_MAGIC);
    frame.push(FRAME_VERSION);
    frame.push(0);
    frame.extend_from_slice(&0u16.to_le_bytes());
    frame.extend_from_slice(&id.get().to_le_bytes());
    frame.extend_from_slice(&payload_len.to_le_bytes());
    let header_checksum = crc32c::crc32c(&frame);
    frame.extend_from_slice(&header_checksum.to_le_bytes());
    frame.extend_from_slice(payload);
    let checksum = crc32c::crc32c(&frame);
    frame.extend_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

// Start just after the verified container header. Only an incomplete
// final frame may leave bytes beyond the last indexed boundary.
fn scan_frames(
    file: impl Read,
    length: u64,
    limits: Option<UndoLimits>,
    visit: &mut Visitor<'_>,
) -> Result<Vec<UndoFrame>, UndoStoreError> {
    if limits.is_some_and(|limit| length > limit.bytes()) {
        return Err(UndoStoreError::Corruption("undo file exceeds format bound"));
    }
    let mut index = Vec::new();
    let mut digest = UndoDigest::default();
    let mut offset = UNDO_HEADER_BYTES as u64;
    let mut header = [0u8; FRAME_HEADER_SIZE];
    let mut input = io::BufReader::with_capacity(64 * 1024, file);
    let mut frame = Vec::new();

    while offset < length {
        if limits.is_some_and(|limit| index.len() >= limit.records) {
            return Err(UndoStoreError::Corruption("too many undo frames"));
        }
        let remaining = length - offset;
        if remaining < FRAME_HEADER_SIZE as u64 {
            break;
        }
        input.read_exact(&mut header).map_err(open_error)?;
        validate_header(&header)?;
        let raw_id =
            read_u64(&header, 8).ok_or(UndoStoreError::Corruption("missing version ID"))?;
        let expected_id = u64::try_from(index.len())
            .map_err(|_| UndoStoreError::VersionIdExhausted)?
            .checked_add(1)
            .ok_or(UndoStoreError::VersionIdExhausted)?;
        if raw_id != expected_id {
            return Err(UndoStoreError::Corruption(
                "retained undo version IDs are not contiguous",
            ));
        }
        let payload_len = read_u32(&header, 16)
            .ok_or(UndoStoreError::Corruption("missing payload length"))?
            as usize;
        if payload_len > MAX_UNDO_RECORD_BYTES
            || limits.is_some_and(|limit| payload_len > limit.payload)
        {
            return Err(UndoStoreError::Corruption(
                "retained undo payload exceeds the size bound",
            ));
        }
        let frame_len = FRAME_HEADER_SIZE
            .checked_add(payload_len)
            .and_then(|length| length.checked_add(FRAME_CHECKSUM_SIZE))
            .ok_or(UndoStoreError::Corruption("undo frame length overflows"))?;
        let frame_length =
            u64::try_from(frame_len).map_err(|_| UndoStoreError::FileOffsetExhausted)?;
        if remaining < frame_length {
            break;
        }
        frame.resize(frame_len, 0);
        frame[..FRAME_HEADER_SIZE].copy_from_slice(&header);
        input
            .read_exact(&mut frame[FRAME_HEADER_SIZE..])
            .map_err(open_error)?;
        visit_frame(&frame, VersionId::new(raw_id), &mut digest, visit)?;
        offset += frame_length;
        index.push(UndoFrame {
            end: offset,
            digest,
        });
    }

    Ok(index)
}

fn open_error(source: io::Error) -> UndoStoreError {
    UndoStoreError::Io {
        operation: UndoIoOperation::Open,
        source,
    }
}

fn repair_tail(file: &File, valid_len: u64, sync_class: SyncClass) -> Result<(), UndoStoreError> {
    file.set_len(valid_len)
        .map_err(|source| UndoStoreError::Io {
            operation: UndoIoOperation::Repair,
            source,
        })?;
    sync_file_all(file, sync_class).map_err(|source| UndoStoreError::Io {
        operation: UndoIoOperation::Repair,
        source,
    })?;
    Ok(())
}

fn validate_header(header: &[u8]) -> Result<(), UndoStoreError> {
    if header.len() != FRAME_HEADER_SIZE || header[..4] != FRAME_MAGIC {
        return Err(UndoStoreError::Corruption("invalid undo frame magic"));
    }
    if header[4] != FRAME_VERSION || header[5] != 0 || header[6..8] != [0, 0] {
        return Err(UndoStoreError::Corruption(
            "unsupported undo frame version or flags",
        ));
    }
    if read_u32(header, HEADER_CHECKSUM_OFFSET)
        != Some(crc32c::crc32c(&header[..HEADER_CHECKSUM_OFFSET]))
    {
        return Err(UndoStoreError::Corruption("undo header checksum mismatch"));
    }
    Ok(())
}

fn visit_frame(
    frame: &[u8],
    id: VersionId,
    digest: &mut UndoDigest,
    visit: &mut Visitor<'_>,
) -> Result<(), UndoStoreError> {
    let record = decode_frame(frame, id, digest)?;
    visit(id, *digest, &record)
}

#[cfg(test)]
thread_local! {
    pub(super) static FRAME_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static INDEXED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn verify_indexed(
    bytes: &[u8],
    id: VersionId,
    previous: UndoFrame,
    frame: UndoFrame,
) -> Result<MvccRecord, UndoStoreError> {
    let mut digest = previous.digest;
    let record = decode_frame(bytes, id, &mut digest)?;
    if digest != frame.digest {
        return Err(UndoStoreError::Corruption(
            "undo payload disagrees with index",
        ));
    }
    Ok(record)
}

fn decode_frame(
    frame: &[u8],
    expected_id: VersionId,
    digest: &mut UndoDigest,
) -> Result<MvccRecord, UndoStoreError> {
    #[cfg(test)]
    FRAME_CHECKS.set(FRAME_CHECKS.get() + 1);
    if frame.len() < FRAME_HEADER_SIZE + FRAME_CHECKSUM_SIZE {
        return Err(UndoStoreError::Corruption("truncated complete undo frame"));
    }
    let header = &frame[..FRAME_HEADER_SIZE];
    validate_header(header)?;
    let raw_id = read_u64(header, 8).ok_or(UndoStoreError::Corruption("missing version ID"))?;
    if raw_id != expected_id.get() {
        return Err(UndoStoreError::Corruption(
            "undo frame ID disagrees with index",
        ));
    }
    let payload_len =
        read_u32(header, 16).ok_or(UndoStoreError::Corruption("missing payload length"))? as usize;
    let expected_len = FRAME_HEADER_SIZE
        .checked_add(payload_len)
        .and_then(|length| length.checked_add(FRAME_CHECKSUM_SIZE))
        .ok_or(UndoStoreError::Corruption("undo frame length overflows"))?;
    if frame.len() != expected_len {
        return Err(UndoStoreError::Corruption(
            "undo frame length disagrees with header",
        ));
    }
    let checksum_offset = expected_len - FRAME_CHECKSUM_SIZE;
    let stored = u32::from_le_bytes(
        frame[checksum_offset..]
            .try_into()
            .map_err(|_| UndoStoreError::Corruption("invalid undo checksum field"))?,
    );
    if crc32c::crc32c(&frame[..checksum_offset]) != stored {
        return Err(UndoStoreError::Corruption("undo frame checksum mismatch"));
    }
    let payload = &frame[FRAME_HEADER_SIZE..checksum_offset];
    let record = MvccRecord::from_bytes(payload)?;
    validate_predecessor(&record, expected_id)?;
    digest.extend(payload);
    Ok(record)
}

fn read_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    Some(u32::from_le_bytes(bytes.get(offset..end)?.try_into().ok()?))
}

fn read_u64(bytes: &[u8], offset: usize) -> Option<u64> {
    let end = offset.checked_add(8)?;
    Some(u64::from_le_bytes(bytes.get(offset..end)?.try_into().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vnext::store::{decode_bound_header, encode_bound_header};
    use crate::vnext::{CommitSeq, MvccValue, RecordOwner, StoreDirectory, TxnId};
    use std::fs;
    use std::path::{Path, PathBuf};

    fn record(txn: u64, previous: Option<u64>, value: &[u8]) -> MvccRecord {
        MvccRecord::new(
            RecordOwner::Transaction(TxnId::new(txn)),
            previous.map(VersionId::new),
            MvccValue::Inline(value.to_vec()),
        )
    }

    fn store_dir(directory: &Path) -> PathBuf {
        directory.join("undo.log")
    }

    #[test]
    fn startup_read_calls_scale_with_bytes_not_frame_count() {
        struct Counted {
            file: File,
            reads: usize,
        }
        impl Read for Counted {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                self.reads += 1;
                self.file.read(out)
            }
        }

        // Equal byte totals, with frame boundaries straddling read buffers.
        let overhead = prefix_frame_bytes(&[record(1, None, b"x")]).unwrap() as usize - 1;
        for (count, width) in [(4096, 127), (512, 1016)] {
            let mut file = tempfile::tempfile().unwrap();
            let payload = record(1, None, &vec![7; width - overhead])
                .to_bytes()
                .unwrap();
            for id in 1..=count {
                file.write_all(&encode_frame(VersionId::new(id), &payload).unwrap())
                    .unwrap();
            }
            let bytes = file.stream_position().unwrap();
            assert_eq!(bytes, 4096 * 127);
            file.rewind().unwrap();
            let mut input = Counted { file, reads: 0 };
            let length = bytes + UNDO_HEADER_BYTES as u64;
            let index = scan_frames(&mut input, length, None, &mut |_, _, _| Ok(())).unwrap();
            assert_eq!(index.len() as u64, count);
            assert_eq!(boundary(&index).end, length);
            let batches = bytes.div_ceil(64 * 1024);
            assert!(
                input.reads as u64 <= batches + 1,
                "{count} frames: {} reads",
                input.reads
            );
        }
    }

    #[test]
    fn prefix_visit_releases_the_file_and_never_extends_its_cut() {
        let dir = tempfile::tempdir().unwrap();
        let store = StoreDirectory::create(dir.path()).unwrap();
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).unwrap();
        let mut expected = Vec::new();
        for n in 1..=150 {
            let record = record(n, None, &vec![n as u8; 900 + n as usize % 50]);
            undo.append(&record).unwrap();
            expected.push(record);
        }
        assert!(matches!(
            undo.visit_prefix(1, &mut |_, _, _| unreachable!()),
            Err(UndoStoreError::MissingVersion(_))
        ));
        undo.sync_through(VersionId::new(150)).unwrap();
        let mut seen = 0;
        let mut expected_digest = UndoDigest::default();
        undo.visit_prefix(150, &mut |id, digest, decoded| {
            // No undo-state lock while the visitor runs. Change both the
            // file position and the index before reading the next batch.
            assert!(undo.state.try_lock().is_ok());
            if seen == 0 {
                let next = undo.append(&record(151, Some(150), b"later"))?;
                undo.sync_through(next)?;
            }
            assert_eq!(decoded, &expected[seen]);
            expected_digest.extend(&expected[seen].to_bytes()?);
            assert_eq!(digest, expected_digest);
            seen += 1;
            assert_eq!(id.get(), seen as u64);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, 150);
        assert_eq!(undo.durable_version(), Some(VersionId::new(151)));
    }

    #[test]
    fn append_read_and_group_sync_advance_one_frontier() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
        assert_eq!(undo.store(), store.incarnation());
        assert_eq!(undo.durable_version(), None);

        let first = undo
            .append(&record(1, None, b"first"))
            .expect("first appends");
        let second = undo
            .append(&record(2, Some(first.get()), b"second"))
            .expect("second appends");
        assert_eq!(first, VersionId::new(1));
        assert_eq!(second, VersionId::new(2));
        assert_eq!(undo.durable_version(), None);
        assert_eq!(
            undo.get(first).expect("first reads"),
            record(1, None, b"first")
        );
        assert_eq!(
            undo.get(second).expect("second reads"),
            record(2, Some(1), b"second")
        );

        assert_eq!(
            undo.sync_through(first).expect("sync succeeds"),
            VersionId::new(2)
        );
        assert_eq!(undo.durable_version(), Some(VersionId::new(2)));
    }

    #[test]
    fn reopen_preserves_versions_and_next_identity() {
        let directory = tempfile::tempdir().expect("tempdir");
        let incarnation = {
            let store = StoreDirectory::create(directory.path()).expect("store");
            let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
            let first = undo.append(&record(3, None, b"alpha")).expect("append");
            undo.sync_through(first).expect("sync");
            store.incarnation()
        };

        let store = crate::vnext::store::reopen_after_release(directory.path(), Some(incarnation));
        let undo = UndoStore::open(&store, SyncClass::KernelBarrier).expect("store reopens");
        assert_eq!(undo.durable_version(), Some(VersionId::new(1)));
        assert_eq!(
            undo.get(VersionId::new(1)).expect("version reads"),
            record(3, None, b"alpha")
        );
        assert_eq!(
            undo.append(&record(4, Some(1), b"beta")).expect("append"),
            VersionId::new(2)
        );
    }

    #[test]
    fn valid_empty_undo_container_reopens() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        {
            let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("open");
            assert_eq!(undo.durable_version(), None);
        }
        let path = store_dir(directory.path());
        assert_eq!(
            fs::metadata(&path).expect("metadata").len(),
            UNDO_HEADER_BYTES as u64
        );
        let undo = UndoStore::open(&store, SyncClass::KernelBarrier).expect("reopen");
        assert_eq!(undo.durable_version(), None);
    }

    #[test]
    fn open_never_creates_a_missing_undo_component() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        assert!(matches!(
            UndoStore::open(&store, SyncClass::KernelBarrier),
            Err(UndoStoreError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound
        ));
        assert!(!store_dir(directory.path()).exists());
    }

    #[test]
    fn reopen_truncates_only_an_incomplete_final_frame() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        let original_len;
        {
            let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
            let first = undo.append(&record(5, None, b"stable")).expect("append");
            undo.sync_through(first).expect("sync");
            original_len = fs::metadata(&path).expect("metadata").len();
        }
        let mut file = OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("raw append opens");
        file.write_all(&FRAME_MAGIC[..2])
            .expect("partial tail writes");
        file.sync_all().expect("partial tail persists");
        drop(file);

        let undo = UndoStore::open(&store, SyncClass::KernelBarrier).expect("store repairs");
        assert_eq!(fs::metadata(&path).expect("metadata").len(), original_len);
        assert_eq!(
            undo.get(VersionId::new(1)).expect("version survives"),
            record(5, None, b"stable")
        );
    }

    #[test]
    fn every_truncation_preserves_complete_undo_versions() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        let header = encode_bound_header(UNDO_HEADER_MAGIC, store.incarnation());
        let first = encode_frame(
            VersionId::new(1),
            &record(1, None, b"first").to_bytes().expect("payload"),
        )
        .expect("frame");
        let second = encode_frame(
            VersionId::new(2),
            &record(2, Some(1), b"second").to_bytes().expect("payload"),
        )
        .expect("frame");
        for cut in 1..second.len() {
            let mut bytes = header.to_vec();
            bytes.extend_from_slice(&first);
            bytes.extend_from_slice(&second[..cut]);
            fs::write(&path, bytes).expect("write partial file");
            let undo = UndoStore::open(&store, SyncClass::KernelBarrier).expect("repair");
            assert_eq!(undo.durable_version(), Some(VersionId::new(1)), "cut {cut}");
            let mut expected = header.to_vec();
            expected.extend_from_slice(&first);
            assert_eq!(fs::read(&path).expect("read repaired file"), expected);
            assert_eq!(
                undo.get(VersionId::new(1)).expect("read"),
                record(1, None, b"first")
            );
        }
    }

    #[test]
    fn corrupt_lengths_fail_without_truncating_the_file() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        let header = encode_bound_header(UNDO_HEADER_MAGIC, store.incarnation());
        let frame = encode_frame(
            VersionId::new(1),
            &record(1, None, b"stable").to_bytes().expect("payload"),
        )
        .expect("frame");
        for byte in 16..20 {
            for bit in 0..8 {
                let mut corrupt = header.to_vec();
                corrupt.extend_from_slice(&frame);
                corrupt[UNDO_HEADER_BYTES + byte] ^= 1 << bit;
                fs::write(&path, &corrupt).expect("write corruption");
                assert!(matches!(
                    UndoStore::open(&store, SyncClass::KernelBarrier),
                    Err(UndoStoreError::Corruption("undo header checksum mismatch"))
                ));
                assert_eq!(fs::read(&path).expect("read unchanged file"), corrupt);
            }
        }
    }

    #[test]
    fn invalid_predecessors_do_not_append_or_fence() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("open");
        for previous in [0, 1, 9] {
            assert!(matches!(
                undo.append(&record(1, Some(previous), b"invalid")),
                Err(UndoStoreError::InvalidPredecessor { .. })
            ));
        }
        assert_eq!(
            fs::metadata(store_dir(directory.path()))
                .expect("metadata")
                .len(),
            UNDO_HEADER_BYTES as u64
        );
        assert_eq!(undo.durable_version(), None);
        assert!(!undo.is_fenced());
        assert_eq!(
            undo.append(&record(1, None, b"valid")).expect("append"),
            VersionId::new(1)
        );
    }

    #[test]
    fn checksummed_self_and_forward_links_fail_closed_on_reopen() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        let header = encode_bound_header(UNDO_HEADER_MAGIC, store.incarnation());
        for previous in [1, 2] {
            let frame = encode_frame(
                VersionId::new(1),
                &record(1, Some(previous), b"invalid")
                    .to_bytes()
                    .expect("payload"),
            )
            .expect("frame");
            let mut bytes = header.to_vec();
            bytes.extend_from_slice(&frame);
            fs::write(&path, &bytes).expect("write invalid link");
            assert!(matches!(
                UndoStore::open(&store, SyncClass::KernelBarrier),
                Err(UndoStoreError::InvalidPredecessor { .. })
            ));
            assert_eq!(fs::read(&path).expect("read unchanged file"), bytes);
        }
    }

    #[test]
    fn complete_checksum_corruption_fails_closed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        {
            let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
            let first = undo.append(&record(7, None, b"stable")).expect("append");
            undo.sync_through(first).expect("sync");
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("raw file opens");
        let frame_payload_offset = UNDO_HEADER_BYTES as u64 + FRAME_HEADER_SIZE as u64;
        file.seek(SeekFrom::Start(frame_payload_offset))
            .expect("seek");
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).expect("read byte");
        byte[0] ^= 0x80;
        file.seek(SeekFrom::Start(frame_payload_offset))
            .expect("seek back");
        file.write_all(&byte).expect("corruption writes");
        file.sync_all().expect("corruption persists");
        drop(file);

        assert!(matches!(
            UndoStore::open(&store, SyncClass::KernelBarrier),
            Err(UndoStoreError::Corruption("undo frame checksum mismatch"))
        ));
    }

    #[test]
    fn zero_and_missing_versions_fail_without_changing_frontier() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
        assert!(matches!(
            undo.get(VersionId::new(0)),
            Err(UndoStoreError::ReservedVersion)
        ));
        assert!(matches!(
            undo.sync_through(VersionId::new(1)),
            Err(UndoStoreError::MissingVersion(id)) if id == VersionId::new(1)
        ));
        assert_eq!(undo.durable_version(), None);
    }

    #[test]
    fn frozen_and_tombstone_records_round_trip_through_store() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("store opens");
        let frozen = MvccRecord::new(
            RecordOwner::Frozen(CommitSeq::new(9)),
            None,
            MvccValue::Tombstone,
        );
        let id = undo.append(&frozen).expect("append");
        assert_eq!(undo.get(id).expect("read"), frozen);
    }

    fn expect_header_failure(bytes: &[u8], store: StoreIncarnation) {
        assert!(
            decode_bound_header(bytes, UNDO_HEADER_MAGIC, Path::new("undo.log")).is_err()
                || decode_bound_header(bytes, UNDO_HEADER_MAGIC, Path::new("undo.log"))
                    .is_ok_and(|decoded| decoded != store),
            "header must fail or resolve to a foreign incarnation"
        );
    }

    #[test]
    fn undo_header_golden_layout_and_crc_coverage() {
        let incarnation = crate::vnext::ids::test_incarnation(11);
        let header = encode_bound_header(UNDO_HEADER_MAGIC, incarnation);
        assert_eq!(header.len(), UNDO_HEADER_BYTES);
        assert_eq!(&header[..4], b"OMUA");
        assert_eq!(header[4], 1);
        assert_eq!(header[5], 0);
        assert_eq!(u16::from_le_bytes([header[6], header[7]]), 32);
        assert_eq!(&header[8..24], incarnation.as_bytes());
        assert_eq!(&header[24..28], &[0, 0, 0, 0]);
        assert_eq!(
            u32::from_le_bytes(header[28..32].try_into().expect("checksum")),
            crc32c::crc32c(&header[..28])
        );
        assert_eq!(
            decode_bound_header(&header, UNDO_HEADER_MAGIC, Path::new("undo.log"))
                .expect("golden header"),
            incarnation
        );
    }

    #[test]
    fn undo_header_field_mutations_fail_closed() {
        let incarnation = crate::vnext::ids::test_incarnation(11);
        let foreign = crate::vnext::ids::test_incarnation(12);
        let header = encode_bound_header(UNDO_HEADER_MAGIC, incarnation);
        let path = Path::new("undo.log");

        let mutate = |offset: usize, value: u8| {
            let mut bytes = header;
            bytes[offset] = value;
            bytes
        };
        for bytes in [
            mutate(0, b'X'),
            mutate(4, 2),
            mutate(5, 1),
            mutate(6, 33),
            mutate(24, 1),
        ] {
            assert!(decode_bound_header(&bytes, UNDO_HEADER_MAGIC, path).is_err());
        }

        // A recomputed-CRC file with a zero incarnation still fails.
        let mut zero = header;
        zero[8..24].fill(0);
        let crc = crc32c::crc32c(&zero[..28]);
        zero[28..32].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_bound_header(&zero, UNDO_HEADER_MAGIC, path).is_err());

        // The wrong magic and a stale CRC fail.
        assert!(decode_bound_header(&header, *b"OMU2", path).is_err());
        assert!(
            decode_bound_header(&mutate(28, header[28] ^ 0x01), UNDO_HEADER_MAGIC, path).is_err()
        );

        // A valid header decodes to its own incarnation, never a foreign one.
        assert_eq!(
            decode_bound_header(&header, UNDO_HEADER_MAGIC, path).expect("valid"),
            incarnation
        );
        assert_ne!(foreign, incarnation);
        expect_header_failure(&header, foreign);
    }

    #[test]
    fn undo_header_truncations_extra_bytes_and_headerless_files_fail() {
        let incarnation = crate::vnext::ids::test_incarnation(13);
        let header = encode_bound_header(UNDO_HEADER_MAGIC, incarnation);
        for cut in 0..UNDO_HEADER_BYTES {
            assert!(
                decode_bound_header(&header[..cut], UNDO_HEADER_MAGIC, Path::new("undo.log"))
                    .is_err()
            );
        }
        let mut extended = header.to_vec();
        extended.push(0);
        assert!(decode_bound_header(&extended, UNDO_HEADER_MAGIC, Path::new("undo.log")).is_err());
        assert!(decode_bound_header(&[], UNDO_HEADER_MAGIC, Path::new("undo.log")).is_err());
    }

    #[test]
    fn undo_header_truncations_fail_without_modifying_the_file() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        {
            let undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("open");
            let id = undo.append(&record(1, None, b"stable")).expect("append");
            undo.sync_through(id).expect("sync");
        }
        let original = fs::read(&path).expect("read");
        for cut in 0..UNDO_HEADER_BYTES {
            fs::write(&path, &original[..cut]).expect("truncate");
            assert!(
                matches!(
                    UndoStore::open(&store, SyncClass::KernelBarrier),
                    Err(UndoStoreError::Store(StoreError::Corruption { .. }))
                ),
                "truncation at {cut} must fail as corruption"
            );
            assert_eq!(
                fs::read(&path).expect("read unchanged"),
                original[..cut],
                "truncation at {cut} must not be repaired"
            );
        }
    }

    #[test]
    fn headerless_and_empty_files_fail_as_corruption() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let path = store_dir(directory.path());
        let frame = encode_frame(
            VersionId::new(1),
            &record(1, None, b"headerless").to_bytes().expect("payload"),
        )
        .expect("frame");
        for bytes in [Vec::new(), frame] {
            fs::write(&path, &bytes).expect("write");
            assert!(matches!(
                UndoStore::open(&store, SyncClass::KernelBarrier),
                Err(UndoStoreError::Store(StoreError::Corruption { .. }))
            ));
            assert_eq!(fs::read(&path).expect("read unchanged"), bytes);
        }
    }

    #[test]
    fn foreign_incarnation_fails_closed() {
        let source_dir = tempfile::tempdir().expect("source tempdir");
        let source_store = StoreDirectory::create(source_dir.path()).expect("source store");
        {
            let undo = UndoStore::create(&source_store, SyncClass::KernelBarrier).expect("open");
            let id = undo.append(&record(1, None, b"source")).expect("append");
            undo.sync_through(id).expect("sync");
        }
        let target_dir = tempfile::tempdir().expect("target tempdir");
        let target_store = StoreDirectory::create(target_dir.path()).expect("target store");
        fs::copy(store_dir(source_dir.path()), store_dir(target_dir.path())).expect("copy undo");
        assert!(matches!(
            UndoStore::open(&target_store, SyncClass::KernelBarrier),
            Err(UndoStoreError::Store(StoreError::ForeignIncarnation { .. }))
        ));
    }

    #[test]
    fn undo_store_component_claim_is_exclusive() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = StoreDirectory::create(directory.path()).expect("store");
        let _undo = UndoStore::create(&store, SyncClass::KernelBarrier).expect("open");
        assert!(matches!(
            UndoStore::open(&store, SyncClass::KernelBarrier),
            Err(UndoStoreError::Store(StoreError::ComponentBusy(_)))
        ));
    }
}
