//! One mandatory map of immutable resolved images. The cut can also
//! pin one unresolved installation in the immutable WAL. Never derive a
//! decision from the live frontier or from the end of a checkpoint scan.

mod images;
mod recycle;
use super::*;
use crate::vnext::segment_log::WAL_HEADER_BYTES;
use images::Arena;
pub(in crate::vnext::resident) use recycle::{reclaim, recycle};
use std::fs::{self, File};
use std::io::{Read, Write};

const NAME: &str = "resident.base";
const BUILD: &str = "resident.build";
const RESERVE: &str = "resident.reserve";
// Store header, nine u64 fields, WAL and undo anchors and manifest CRC.
const FIXED: usize = HEADER_BYTES + 9 * 8 + 64 + 4;
const LIMIT: usize = FIXED + OBJECTS * 32 + FRAMES * 32;

fn coverage(
    wal: &SegmentedFileLogDevice,
    resume: usize,
    undo: u64,
) -> Result<PageDependencies, ResidentError> {
    let wal = Lsn::from_wal_position(wal.resident_epoch(), resume as u64)
        .ok_or(Invalid("invalid image WAL boundary"))?;
    Ok(PageDependencies::new(
        wal,
        (undo != 0).then_some(VersionId::new(undo)),
    ))
}

fn lsn(wal: &SegmentedFileLogDevice, prefix: &SegmentReader) -> Result<Lsn, ResidentError> {
    Lsn::from_wal_position(wal.resident_epoch(), prefix.end() as u64)
        .ok_or(Invalid("invalid checkpoint position"))
}

fn seed_prefix(
    layout: Layout,
    wal: &SegmentedFileLogDevice,
) -> Result<SegmentReader, ResidentError> {
    let mut prefix = wal.resident_prefix(layout.max_frame())?;
    if prefix.end() != WAL_HEADER_BYTES + SEED_BYTES as usize {
        return Err(Invalid("invalid seed length"));
    }
    prefix.hash_through(prefix.end())?;
    Ok(prefix)
}

pub(in crate::vnext::resident) fn initialize(
    layout: Layout,
    wal: &SegmentedFileLogDevice,
) -> Result<(Replay, usize), ResidentError> {
    let prefix = seed_prefix(layout, wal)?;
    let mut arena = Arena::create(layout, wal)?;
    let state = Replay {
        layout,
        ..Replay::default()
    };
    let build = fresh(wal.resident_directory(), BUILD, manifest_bytes(&state))?;
    stage_map(wal, &state, &prefix, prefix.end(), &mut arena, build)?;
    publish(wal.resident_directory())?;
    Ok((state, prefix.end()))
}

pub(in crate::vnext::resident) fn checkpoint(
    core: &Core,
    budget: u64,
) -> Result<(CommitSeq, usize), ResidentError> {
    let layout = core.layout;
    let wal = core.wal.segment();
    let undo = &core.undo;
    let mut prefix = wal.resident_prefix(layout.max_frame())?;
    #[cfg(test)]
    tests::checkpoint::stage("captured");
    // A prior rename may have succeeded without a confirmed directory
    // sync. Stabilize the selected manifest before reusing any other slot.
    durable_fs::fsync_dir(wal.resident_directory())?;
    let mut arena = Arena::open(layout, wal)?;
    let selected = load_map(wal, &mut prefix, &mut arena)?;
    let history = selected.verify_history(|n, visit| {
        undo.visit_prefix(n, visit)?;
        Ok(undo)
    })?;
    let Selected {
        mut state,
        floor,
        crossing,
        ..
    } = selected;
    let resume = state.advance(&mut prefix, floor, crossing, &history, false)?;
    validate_map(&state)?;
    wal.sync_through(lsn(wal, &prefix)?)?;
    check_budget(&state, 0, budget)?;
    let build = core.checkpoint_file(&arena, resume, manifest_bytes(&state))?;
    #[cfg(test)]
    tests::checkpoint::stage("created");
    stage_map(wal, &state, &prefix, resume, &mut arena, build)?;
    publish(wal.resident_directory())?;
    Ok((state.cut, resume))
}

fn validate_map(state: &Replay) -> Result<(), ResidentError> {
    let buffer = BufferPool::resident(FRAMES, state.layout.page_bytes())?;
    let objects = std::array::from_fn(|_| OnceLock::new());
    state.install(&buffer, &objects)?;
    Ok(())
}

fn reserve_extent(file: &File, bytes: u64) -> io::Result<()> {
    #[cfg(test)]
    if tests::checkpoint::DENY_EXTENTS.get()
        || tests::maintenance::DENY_REARM.load(Ordering::Relaxed)
    {
        return Err(io::ErrorKind::StorageFull.into());
    }
    if !crate::space::reserve_file(file, bytes)? {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(())
}

fn manifest_bytes(state: &Replay) -> u64 {
    (FIXED + state.objects.len() * 32 + (state.pages.len() + state.chunks().count()) * 16) as u64
}

// The selected map stays pinned and the candidate is immutable through
// publication. Charge even reused slots, but not unchanged placements.
fn check_budget(state: &Replay, successor: u64, budget: u64) -> Result<(), ResidentError> {
    let copies = state
        .pages
        .values()
        .filter(|page| page.location.is_none())
        .count();
    let required = manifest_bytes(state) + copies as u64 * state.layout.image_bytes() + successor;
    if required > budget {
        return Err(ResidentError::CopyPressure { required });
    }
    Ok(())
}

// Scratch names are never restart authority. Do not reuse a file left
// by a previous open: its extent reservation may not have survived.
fn fresh(dir: &Path, name: &str, bytes: u64) -> Result<File, ResidentError> {
    let scratch = dir.join(name);
    match fs::remove_file(&scratch) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let file = File::create_new(scratch)?;
    reserve_extent(&file, bytes)?;
    Ok(file)
}

impl Writer {
    // Acquired before follower enrollment. The same grant covers both
    // members including a cancelled leader.
    pub(in crate::vnext::resident) fn reserve_checkpoint(
        &mut self,
        layout: Layout,
        wal: &SegmentedFileLogDevice,
    ) -> Result<(), ResidentError> {
        if self.checkpoint_reserve.is_none() {
            Arena::open(layout, wal)?.reserve_all()?;
            self.checkpoint_reserve = Some(fresh(wal.resident_directory(), RESERVE, LIMIT as u64)?);
        }
        Ok(())
    }
}

impl Core {
    fn checkpoint_file(
        &self,
        arena: &Arena,
        resume: usize,
        bytes: u64,
    ) -> Result<File, ResidentError> {
        let wal = self.wal.segment();
        let dir = wal.resident_directory();
        // Never wait on a writer during installation or sync. Only take
        // the reserve if this checkpoint covers the entire admitted prefix.
        // Holding the writer grant across the name transfer ensures a new
        // installer cannot race it and must rearm before editing pages.
        // An inspection must not masquerade as an installer and force
        // a fresh allocation. Exclude just the diagnostic sample during
        // the probe; never wait for the writer or hold the window over I/O.
        let probe = {
            let _window = self.window.lock().map_err(|_| ResidentError::Fenced)?;
            self.writer.try_lock()
        };
        match probe {
            Ok(mut writer) => {
                if writer.checkpoint_reserve.is_none() {
                    // Reopened, with no installation since the last cut.
                    arena.reserve_all()?;
                } else if wal.resident_end()? == resume as u64 {
                    fs::rename(dir.join(RESERVE), dir.join(BUILD))?;
                    return Ok(writer.checkpoint_reserve.take().expect("reserved manifest"));
                }
            }
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(ResidentError::Fenced),
            Err(std::sync::TryLockError::WouldBlock) => {
                // A first installer may still be extending the arena. Do
                // not issue a competing physical reservation at the tail.
                if !arena.full_extent()? {
                    return Err(ResidentError::Busy);
                }
            }
        }
        // A crossing or newer installation still owns the standing grant.
        fresh(dir, BUILD, bytes)
    }
}

fn stage_map(
    wal: &SegmentedFileLogDevice,
    state: &Replay,
    prefix: &SegmentReader,
    resume: usize,
    arena: &mut Arena,
    mut file: File,
) -> Result<(), ResidentError> {
    if prefix.position() != prefix.end() {
        return Err(Invalid("incomplete checkpoint checksum"));
    }
    let dependencies = coverage(wal, resume, state.undo)?;
    let mut out = state.layout.header(wal.store());
    for field in [
        wal.resident_epoch(),
        state.start_owner,
        state.start_undo,
        prefix.end() as u64,
        resume as u64,
        state.last_owner,
        state.cut.get(),
        state.undo,
        state.objects.len() as u64,
    ] {
        out.extend_from_slice(&field.to_le_bytes());
    }
    out.extend_from_slice(&prefix.anchor()?);
    out.extend_from_slice(&state.undo_digest.0);
    // Dense logical page IDs give the placement array its canonical order.
    for (id, (creator, meta)) in &state.objects {
        for field in [
            id.get(),
            *creator,
            meta.root().get(),
            meta.next_page().get(),
        ] {
            out.extend_from_slice(&field.to_le_bytes());
        }
        for page in 0..meta.next_page().get() {
            let key = PageKey::new(*id, PageId::new(page));
            let location = arena.place(key, &state.pages[&key], dependencies)?;
            out.extend_from_slice(&location.offset().to_le_bytes());
            out.extend_from_slice(&u64::from(location.checksum()).to_le_bytes());
        }
    }
    // The sparse suffix carries explicit keys, in descending order.
    for (&key, image) in state.chunks() {
        let location = arena.place(key, image, dependencies)?;
        for word in [
            key.object().get(),
            key.page().get(),
            location.offset(),
            u64::from(location.checksum()),
        ] {
            out.extend_from_slice(&word.to_le_bytes());
        }
    }
    arena.sync()?;
    out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    debug_assert_eq!(manifest_bytes(state), out.len() as u64);
    file.write_all(&out)?;
    file.sync_all()?;
    drop(file);
    #[cfg(test)]
    tests::checkpoint::stage("synced");
    Ok(())
}

fn publish(dir: &Path) -> Result<(), ResidentError> {
    fs::rename(dir.join(BUILD), dir.join(NAME))?;
    #[cfg(test)]
    tests::checkpoint::stage("renamed");
    durable_fs::fsync_dir(dir)?;
    #[cfg(test)]
    tests::checkpoint::stage("published");
    Ok(())
}

struct Recovered<U> {
    state: Replay,
    floor: usize,
    arena: Arena,
    undo: U,
}

// Startup opens and indexes undo while validating the selection. A live
// rotation instead checks the existing handle through the selected cut.
fn recover<U: Borrow<UndoStore>>(
    layout: Layout,
    wal: &SegmentedFileLogDevice,
    prefix: &mut SegmentReader,
    history: impl FnOnce(u64, &mut undo_store::Visitor<'_>) -> Result<U, UndoStoreError>,
) -> Result<Recovered<U>, ResidentError> {
    let mut arena = Arena::open(layout, wal)?;
    let selected = load_map(wal, prefix, &mut arena)?;
    let history = selected.verify_history(history)?;
    let Selected {
        mut state,
        floor,
        crossing,
        ..
    } = selected;
    // Recovery does not publish a new checkpoint; retain the selected floor.
    state.advance(prefix, floor, crossing, &history, true)?;
    let undo = history.undo;
    state.check_tail(undo.borrow())?;
    Ok(Recovered {
        state,
        floor,
        arena,
        undo,
    })
}

fn manifest(dir: &Path) -> Result<Vec<u8>, ResidentError> {
    let mut file = File::open(dir.join(NAME))?;
    let len = file.metadata()?.len();
    if !(4..=LIMIT as u64).contains(&len) {
        return Err(Invalid("invalid checkpoint length"));
    }
    let mut payload = vec![0; len as usize - 4];
    file.read_exact(&mut payload)?;
    let mut checksum = [0; 4];
    file.read_exact(&mut checksum)?;
    if crc32c::crc32c(&payload) != u32::from_le_bytes(checksum) {
        return Err(Invalid("checkpoint checksum mismatch"));
    }
    Ok(payload)
}

fn checked_payload(
    payload: &[u8],
    store: StoreIncarnation,
) -> Result<(Layout, &[u8]), ResidentError> {
    let bad = Invalid("wrong checkpoint store or format");
    let layout = match payload.get(..4) {
        Some(magic) if magic == Layout::Standard.magic() => Layout::Standard,
        #[cfg(test)]
        Some(magic) if magic == Layout::Tiny.magic() => Layout::Tiny,
        _ => return Err(bad),
    };
    let input = payload
        .strip_prefix(layout.header(store).as_slice())
        .ok_or(bad)?;
    Ok((layout, input))
}

fn open_selected(
    store: &StoreDirectory,
    minimum: CommitSeq,
) -> Result<(SegmentedFileLogDevice, Recovered<UndoStore>), ResidentError> {
    let bytes = manifest(store.directory())?;
    let (layout, mut input) = checked_payload(&bytes, store.incarnation())?;
    let epoch =
        u32::try_from(number(&mut input)?).map_err(|_| Invalid("invalid checkpoint epoch"))?;
    Arena::verify_layout(store, layout)?;
    let config = layout.config();
    SegmentedFileLogDevice::open_resident(
        store,
        config,
        epoch,
        layout.max_frame(),
        |wal, prefix| {
            let Recovered {
                state,
                floor,
                arena,
                undo,
            } = recover(layout, wal, prefix, |_, visit| {
                UndoStore::scan_epoch(store, config.sync_class, Some(layout.undo()), epoch, visit)
            })?;
            if state.cut < minimum {
                return Err(ResidentError::RecoveryBehind {
                    required: minimum,
                    recovered: state.cut,
                });
            }
            let undo = undo.finish()?;
            #[cfg(test)]
            tests::checkpoint::stage("undo-repaired");
            Ok(Recovered {
                state,
                floor,
                arena,
                undo,
            })
        },
    )
}

pub(in crate::vnext::resident) fn open_epoch(
    store: &StoreDirectory,
    minimum: CommitSeq,
) -> Result<(SegmentedFileLogDevice, UndoStore, EpochStart), ResidentError> {
    let (
        wal,
        Recovered {
            state, floor, undo, ..
        },
    ) = open_selected(store, minimum)?;
    Ok((wal, undo, EpochStart::Reopen(state, floor)))
}

struct Selected {
    state: Replay,
    floor: usize,
    crossing: Option<LogRecord>,
    rollback_digest: UndoDigest,
}

impl Selected {
    // Check both the seed and the map's cut in the same pass, including
    // overflow references no current head needs. The open scan can also
    // see later frames: their pages arrive during WAL replay.
    fn verify_history<T>(
        &self,
        scan: impl FnOnce(u64, &mut undo_store::Visitor<'_>) -> Result<T, UndoStoreError>,
    ) -> Result<History<T>, ResidentError> {
        let state = &self.state;
        let mut suffix = Vec::new();
        let remaining = MAX_INSTALLS - (state.last_owner - state.start_owner);
        let mut digest = UndoDigest::default();
        let mut rollback = digest;
        let mut seen = 0;
        let result = scan(state.undo, &mut |id, prefix, record| {
            if id.get() <= state.undo {
                seen = id.get();
                digest = prefix;
                if seen == state.start_undo {
                    rollback = digest;
                }
                state.check_value(record, |_| true).map_err(|_| {
                    UndoStoreError::Corruption("invalid checkpoint overflow dependency")
                })?;
            } else {
                // Includes any unreferenced final batch. Even a malformed
                // file cannot charge the much larger rollback seed budget.
                if suffix.len() >= remaining as usize * MAX_WRITES {
                    return Err(UndoStoreError::Corruption("excess resident undo suffix"));
                }
                suffix.push(UndoCheck::new(record, prefix));
            }
            Ok(())
        })?;
        if seen != state.undo {
            return Err(Invalid("invalid checkpoint bounds"));
        }
        if self.rollback_digest != rollback {
            return Err(Invalid("invalid checkpoint anchor"));
        }
        if digest != state.undo_digest {
            return Err(Invalid("checkpoint undo mismatch"));
        }
        Ok(History {
            undo: result,
            covered: state.undo,
            suffix,
        })
    }
}

fn load_map(
    wal: &SegmentedFileLogDevice,
    prefix: &mut SegmentReader,
    arena: &mut Arena,
) -> Result<Selected, ResidentError> {
    let payload = manifest(wal.resident_directory())?;
    let (layout, mut input) = checked_payload(&payload, wal.store())?;
    if layout != arena.layout {
        return Err(Invalid("checkpoint layout changed"));
    }
    if number(&mut input)? != wal.resident_epoch() {
        return Err(Invalid("wrong checkpoint epoch"));
    }
    let start_owner = number(&mut input)?;
    let start_undo = number(&mut input)?;
    let end =
        usize::try_from(number(&mut input)?).map_err(|_| Invalid("invalid checkpoint end"))?;
    let resume =
        usize::try_from(number(&mut input)?).map_err(|_| Invalid("invalid checkpoint floor"))?;
    let mut state = Replay {
        layout,
        start_owner,
        start_undo,
        last_owner: number(&mut input)?,
        cut: CommitSeq::new(number(&mut input)?),
        undo: number(&mut input)?,
        ..Replay::default()
    };
    let count = number(&mut input)?;
    let digest = input.split_off(..32).ok_or(Invalid("short WAL anchor"))?;
    state.undo_digest = undo_anchor(&mut input)?;
    if end > prefix.end() {
        return Err(Invalid("missing checkpoint WAL prefix"));
    }
    // Check the fixed seed before retaining a possible crossing frame.
    // Only the rollback digest needs the later history pass.
    let rollback_digest = {
        let seed = prefix.record()?;
        let LogRecord::ResidentInstall { images, .. } = &seed else {
            return Err(Invalid("invalid checkpoint anchor"));
        };
        let digest = UndoDigest(
            *images
                .last_chunk()
                .ok_or(Invalid("short rollback digest"))?,
        );
        if seed != seed_record(layout, wal.store(), start_owner, start_undo, digest) {
            return Err(Invalid("invalid checkpoint anchor"));
        }
        digest
    };
    let first = prefix.position();
    if !(first..=end).contains(&resume) {
        return Err(Invalid("invalid checkpoint anchor"));
    }
    let epoch = wal.resident_epoch();
    if !(epoch..=epoch * MAX_INSTALLS).contains(&start_owner)
        || !(start_owner..=start_owner + MAX_INSTALLS).contains(&state.last_owner)
        || state.cut.get() > state.last_owner
        || count > OBJECTS as u64
        // A compacted seed can discard every provisional object from
        // an all-abort epoch, but must still advance the owner sequence.
        || (count == 0 && (state.cut.get() != 0 || state.last_owner != start_owner || state.undo != 0))
        || (count != 0 && state.last_owner == 0)
        || (resume == first) != (state.last_owner == start_owner)
        || (epoch == 0 && start_undo != 0)
        || state.undo < start_undo
        || state.undo - start_undo > (state.last_owner - start_owner) * MAX_WRITES as u64
        || start_undo > layout.base_undo() as u64
    {
        return Err(Invalid("invalid checkpoint bounds"));
    }
    if resume > first {
        let pos = resume
            .checked_sub(OUTCOME as usize)
            .ok_or(Invalid("short checkpoint floor"))?;
        prefix.hash_through(pos)?;
        if !matches!(prefix.record()?, LogRecord::ResidentOutcome { owner, commit, .. }
            if owner.get() == state.last_owner && commit.is_none_or(|csn| csn == state.cut))
            || prefix.position() != resume
        {
            return Err(Invalid("invalid checkpoint decision boundary"));
        }
    }
    let crossing = if resume < end {
        let record = prefix.record()?;
        if !matches!(record, LogRecord::ResidentInstall { owner, .. } if owner.get() == state.last_owner + 1)
            || prefix.position() != end
        {
            return Err(Invalid("invalid crossing installation"));
        }
        Some(record)
    } else {
        None
    };
    if digest != prefix.anchor()? {
        return Err(Invalid("invalid checkpoint anchor"));
    }
    let dependencies = coverage(wal, resume, state.undo)?;
    let mut previous = StorageObjectId::new(0);
    for _ in 0..count {
        let id = StorageObjectId::new(number(&mut input)?);
        let creator = number(&mut input)?;
        let root = PageId::new(number(&mut input)?);
        let next = PageId::new(number(&mut input)?);
        if id <= previous
            || slot(id).is_err()
            || creator > state.cut.get()
            || root >= next
            || next.get() > (FRAMES - state.pages.len()) as u64
        {
            return Err(Invalid("invalid checkpoint directory"));
        }
        previous = id;
        state
            .objects
            .insert(id, (creator, ObjectMetadata::new(root, next)));
        for page in 0..next.get() {
            let key = PageKey::new(id, PageId::new(page));
            let offset = number(&mut input)?;
            let checksum = u32::try_from(number(&mut input)?)
                .map_err(|_| Invalid("invalid image checksum"))?;
            let image = arena.read(key, ImageLocation::new(offset, checksum), dependencies)?;
            state.pages.insert(key, image);
        }
    }
    // Even a superseded version stays charged until rotation. Require a
    // dense sequence ending at chunk zero for every sparse identity.
    let mut last = None;
    let mut count = 0;
    while !input.is_empty() {
        let key = PageKey::new(
            StorageObjectId::new(number(&mut input)?),
            PageId::new(number(&mut input)?),
        );
        let id = overflow::identity(key);
        if !overflow::is_chunk(key)
            || id.txn_id().get() == 0
            || id.txn_id().get() > state.last_owner
            || id.ordinal() as usize >= MAX_WRITES
            || state.pages.len() == FRAMES
            || last.is_some_and(|prior| key >= prior)
        {
            return Err(Invalid("invalid version page directory"));
        }
        let offset = number(&mut input)?;
        let checksum =
            u32::try_from(number(&mut input)?).map_err(|_| Invalid("invalid version checksum"))?;
        let image = arena.read(key, ImageLocation::new(offset, checksum), dependencies)?;
        let index = key.page().get() as u32;
        if count != 0
            && last.is_none_or(|prev: PageKey| {
                overflow::identity(prev) != id || prev.page().get() != key.page().get() + 1
            })
        {
            return Err(Invalid("noncontiguous version pages"));
        }
        count += 1;
        if index == 0 {
            let len = overflow::length(&image.bytes)?;
            if count != (len + 4).div_ceil(layout.page_bytes()) {
                return Err(Invalid("wrong version page count"));
            }
            count = 0;
        }
        state.pages.insert(key, image);
        last = Some(key);
    }
    if count != 0 {
        return Err(Invalid("incomplete version pages"));
    }
    validate_map(&state)?;
    Ok(Selected {
        state,
        floor: resume,
        crossing,
        rollback_digest,
    })
}
