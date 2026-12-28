//! One mandatory, self-contained map of resolved pages. The cut can also
//! pin one unresolved installation in the immutable WAL. Never derive a
//! decision from the live frontier or from the end of a checkpoint scan.

use super::*;
use crate::vnext::segment_log::WAL_HEADER_BYTES;
use std::fs::{self, File};
use std::io::{Read, Write};

const NAME: &str = "resident.base";
const BUILD: &str = "resident.build";
const LIMIT: usize = 128 + OBJECTS * 32 + FRAMES * PAGE_BYTES;

pub(super) fn lsn(bytes: &[u8]) -> Result<Lsn, ResidentError> {
    Lsn::from_wal_position(0, bytes.len() as u64).ok_or(Invalid("invalid checkpoint position"))
}

pub(in crate::vnext::resident) fn initialize(
    wal: &SegmentedFileLogDevice,
) -> Result<(), ResidentError> {
    let bytes = wal.resident_prefix()?;
    publish(wal, &Replay::default(), &bytes, bytes.len())
}

pub(in crate::vnext::resident) fn checkpoint(
    wal: &SegmentedFileLogDevice,
    undo: &UndoStore,
) -> Result<CommitSeq, ResidentError> {
    let bytes = wal.resident_prefix()?;
    #[cfg(test)]
    tests::checkpoint::stage("captured");
    let (mut state, resume) = load(wal, &bytes, undo)?;
    let resume = state.advance(&bytes, resume, undo, false)?;
    validate_map(&state)?;
    wal.sync_through(lsn(&bytes)?)?;
    publish(wal, &state, &bytes, resume)?;
    Ok(state.cut)
}

fn validate_map(state: &Replay) -> Result<(), ResidentError> {
    let buffer = BufferPool::resident(FRAMES, PAGE_BYTES)?;
    let objects = std::array::from_fn(|_| OnceLock::new());
    state.install(&buffer, &objects, &mut Versions::new())?;
    Ok(())
}

fn publish(
    wal: &SegmentedFileLogDevice,
    state: &Replay,
    bytes: &[u8],
    resume: usize,
) -> Result<(), ResidentError> {
    let mut out = header(wal.store());
    for field in [
        bytes.len() as u64,
        resume as u64,
        u64::from(crc32c::crc32c(bytes)),
        state.last_owner,
        state.cut.get(),
        state.undo,
        state.objects.len() as u64,
    ] {
        out.extend_from_slice(&field.to_le_bytes());
    }
    // Dense, never-reused page IDs make the directory the entire map.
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
            out.extend_from_slice(&state.pages[&PageKey::new(*id, PageId::new(page))]);
        }
    }
    out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    // The store lease and checkpoint mutex exclude competing publishers.
    // Reclaim the single scratch name left by any interrupted build.
    let dir = wal.resident_directory();
    let scratch = dir.join(BUILD);
    match fs::remove_file(&scratch) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let mut file = File::create_new(&scratch)?;
    #[cfg(test)]
    tests::checkpoint::stage("created");
    file.write_all(&out)?;
    file.sync_all()?;
    drop(file);
    #[cfg(test)]
    tests::checkpoint::stage("synced");
    fs::rename(scratch, dir.join(NAME))?;
    #[cfg(test)]
    tests::checkpoint::stage("renamed");
    durable_fs::fsync_dir(dir)?;
    #[cfg(test)]
    tests::checkpoint::stage("published");
    Ok(())
}

pub(super) fn load(
    wal: &SegmentedFileLogDevice,
    bytes: &[u8],
    undo: &UndoStore,
) -> Result<(Replay, usize), ResidentError> {
    let mut file = File::open(wal.resident_directory().join(NAME))?;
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
    let mut input = payload
        .strip_prefix(header(wal.store()).as_slice())
        .ok_or(Invalid("wrong checkpoint store or format"))?;
    let end =
        usize::try_from(number(&mut input)?).map_err(|_| Invalid("invalid checkpoint end"))?;
    let resume =
        usize::try_from(number(&mut input)?).map_err(|_| Invalid("invalid checkpoint floor"))?;
    let digest = number(&mut input)?;
    let mut state = Replay {
        last_owner: number(&mut input)?,
        cut: CommitSeq::new(number(&mut input)?),
        undo: number(&mut input)?,
        ..Replay::default()
    };
    let count = number(&mut input)?;
    let prefix = bytes
        .get(..end)
        .ok_or(Invalid("missing checkpoint WAL prefix"))?;
    let mut first = WAL_HEADER_BYTES;
    if frame(prefix, &mut first)? != base(wal.store())
        || digest != u64::from(crc32c::crc32c(prefix))
        || !(first..=end).contains(&resume)
    {
        return Err(Invalid("invalid checkpoint anchor"));
    }
    if state.last_owner > MAX_INSTALLS
        || state.cut.get() > state.last_owner
        || count > OBJECTS as u64
        || (count == 0) != (state.last_owner == 0)
        || (resume == first) != (state.last_owner == 0)
        || state.undo > state.last_owner * MAX_WRITES as u64
        || state.undo > undo.durable_version().map_or(0, VersionId::get)
    {
        return Err(Invalid("invalid checkpoint bounds"));
    }
    if resume > first {
        let mut pos = resume
            .checked_sub(OUTCOME as usize)
            .ok_or(Invalid("short checkpoint floor"))?;
        if !matches!(frame(prefix, &mut pos)?, LogRecord::ResidentOutcome { owner, commit, .. }
            if owner.get() == state.last_owner && commit.is_none_or(|csn| csn == state.cut))
            || pos != resume
        {
            return Err(Invalid("invalid checkpoint decision boundary"));
        }
    }
    if resume < end {
        let mut pos = resume;
        if !matches!(frame(prefix, &mut pos)?, LogRecord::ResidentInstall { owner, .. } if owner.get() == state.last_owner + 1)
            || pos != end
        {
            return Err(Invalid("invalid crossing installation"));
        }
    }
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
            let image = input
                .split_off(..PAGE_BYTES)
                .ok_or(Invalid("short checkpoint page"))?;
            state
                .pages
                .insert(PageKey::new(id, PageId::new(page)), image.to_vec());
        }
    }
    if !input.is_empty() {
        return Err(Invalid("trailing checkpoint bytes"));
    }
    validate_map(&state)?;
    Ok((state, resume))
}
